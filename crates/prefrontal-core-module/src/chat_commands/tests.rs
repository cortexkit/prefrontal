use std::{
    collections::{BTreeMap, VecDeque},
    path::PathBuf,
    sync::Arc,
};

use chrono::{Local, TimeZone, Timelike};
use prefrontal_core_module::{
    flow_relay::FlowScopeDirectory,
    scope_owner::{self, RunScopeOwner, SyncedView},
    test_runtime::broca::daemon::{FakeSubcDaemon, SyncedScopeOwner},
};
use prefrontal_core_store::{
    inbox::{DndLayerKey, MoveHoldOwner},
    runner_head::{RunnerHeadBinding, RunnerHeadObservation, RunnerHeadPause},
};
use serde_json::json;
use subc_client_rs::{
    test_support::{FrameType, ModuleHarness},
    RouteBindRequest, RouteHandle,
};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

use super::*;
use crate::{bind_identity_tests::initialized_handler_at, desktop_operator_vectors::exchange};

const HEAD: &str = "agent_0123456789abcdef";
const SESSION: &str = "ses_chat_example";

fn subject() -> Value {
    json!({"kind":"session","session":{"runner":"broca","harness":"broca","session":SESSION}})
}

fn request(id: &str, args: Value) -> Value {
    json!({"id":id,"subject":subject(),"args":args,"caller":{"app":"desktop","admission":"operator_app"}})
}

fn run_request(preview: &Value, request_id: &str) -> Value {
    let mut params = preview["request"]["params"].clone();
    params["preview_version"] = preview["reply"]["version"].clone();
    params["request_id"] = json!(request_id);
    params
}

fn reserved(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

async fn bind(
    module: &mut ModuleHarness,
    channel: u16,
    principal: Principal,
    harness: &str,
    session: &str,
) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new(harness, session),
            )
            .with_principal(principal),
        )
        .await
}

struct Samples(BTreeMap<&'static str, Value>);

impl Samples {
    fn new() -> Self {
        Self(BTreeMap::new())
    }

    fn add(&mut self, name: &'static str, mut sample: Value) {
        // Versions are opaque to apps. Normalizing them keeps samples portable
        // across clock time, time zones, and fresh stores.
        if sample["reply"]["version"].is_string() {
            sample["reply"]["version"] = json!("example-preview-version");
        }
        if sample["request"]["params"]["preview_version"].is_string() {
            sample["request"]["params"]["preview_version"] = json!("example-preview-version");
        }
        assert!(self.0.insert(name, sample).is_none());
    }

    fn verify(self, set: &str) {
        let output = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(set);
        let bytes = format!("{}\n", serde_json::to_string_pretty(&self.0).unwrap());
        let sums = format!("{:x}  exchanges.json\n", Sha256::digest(bytes.as_bytes()));
        if std::env::var_os("PREFRONTAL_RECORD_CHAT_COMMANDS").is_some() {
            std::fs::create_dir_all(&output).unwrap();
            std::fs::write(output.join("exchanges.json"), &bytes).unwrap();
            std::fs::write(output.join("SHA256SUMS"), &sums).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(output.join("exchanges.json")).unwrap(),
                bytes
            );
        }
    }
}

#[test]
fn chat_commands_v1_real_handlers_and_recorded_exchanges() {
    let daemon = FakeSubcDaemon::start("chat-commands", vec![]);
    daemon.set_pool_declaration(Some(json!({"harnesses":["broca"]})));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let (handler, root) = initialized_handler_at();
            let state = handler.state().unwrap();
            let store = &state.store;
            std::fs::copy(daemon.connection_file(), state.manager.connection_file()).unwrap();
            store
                .register_inbox_test_head(HEAD, "broca", SESSION)
                .unwrap();
            let binding = RunnerHeadBinding {
                agent_id: HEAD.into(),
                runner_module: "broca".into(),
                harness: "broca".into(),
                native_session: SESSION.into(),
                project_root: root.to_string_lossy().into_owned(),
                model: json!({"provider":"example","model":"example"}),
                plan: json!({}),
                plan_identity: "example-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            };
            store.record_runner_head_plan(&binding, 1).unwrap();
            store
                .mark_runner_head_adopted(HEAD, &binding.plan_identity, 2)
                .unwrap();
            let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
            store.register_head_session_scope(HEAD, 3).unwrap();
            let scope = store.resolve_head_scope(SESSION).unwrap();
            let mut synced = SyncedView::default();
            synced.scopes.insert(scope.scope_ref, scope.scope_epoch);
            let owner: Arc<dyn RunScopeOwner> = Arc::new(SyncedScopeOwner::new(synced));
            scope_owner::set_current_scope_owner(Arc::clone(&owner));

            let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
            // Chat Views names its route; the name must not matter.
            let occ = bind(
                &mut module,
                1360,
                reserved("occipital"),
                "occipital",
                "commands",
            )
            .await;
            let mut samples = Samples::new();
            let label = json!({"principal":"reserved:occipital","surface":"management"});

            for (index, (name, principal, harness, session)) in [
                (
                    "refused-other-module",
                    reserved("example-module"),
                    "example-module",
                    "",
                ),
                (
                    "refused-agent-route",
                    Principal::Direct,
                    "broca",
                    "ses_example_agent",
                ),
                ("refused-direct-app", Principal::Direct, "ck-desktop", ""),
            ]
            .into_iter()
            .enumerate()
            {
                let channel = 1361 + index as u16;
                let route = if name == "refused-direct-app" {
                    module
                        .bind_route(crate::operator_app_authority::desktop_bind_request(
                            channel,
                            harness,
                            "example-install",
                        ))
                        .await
                } else {
                    bind(&mut module, channel, principal, harness, session).await
                };
                for (method, op) in [
                    ("commands.describe", "describe"),
                    ("commands.preview", "preview"),
                    ("commands.run", "run"),
                    (kept_parts::OP, "drop"),
                ] {
                    let denied = exchange(
                        &mut module,
                        route,
                        &json!({"caller":name}),
                        method,
                        json!({"malformed":true}),
                    )
                    .await;
                    assert_eq!(denied["frame"], "error");
                    assert_eq!(denied["reply"]["code"], "caller_not_admitted", "{denied}");
                    if op == "run" {
                        samples.add(name, denied);
                    }
                }
            }

            let describe = exchange(&mut module, occ, &label, "commands.describe", json!({})).await;
            let declared: wire::DescribeReply =
                serde_json::from_value(describe["reply"].clone()).unwrap();
            declared.check().unwrap();
            assert_eq!(
                declared
                    .commands
                    .iter()
                    .map(|command| command.id.as_str())
                    .collect::<Vec<_>>(),
                [STOP, DND]
            );
            samples.add("describe", describe);

            let mut unknown_subject = request(DND, json!({}));
            unknown_subject["subject"]["session"]["session"] = json!("ses_missing_example");
            for (name, code, params) in [
                (
                    "refused-unknown-subject",
                    "unknown_subject",
                    unknown_subject,
                ),
                (
                    "refused-unknown-command",
                    "unknown_command",
                    request("not_a_command", json!({})),
                ),
                (
                    "refused-invalid-args",
                    "invalid_params",
                    request(DND, json!({"until":true})),
                ),
            ] {
                let reply = exchange(&mut module, occ, &label, "commands.preview", params).await;
                assert_eq!(reply["reply"]["code"], code, "{reply}");
                samples.add(name, reply);
            }

            dnd_exchanges(&mut module, occ, &label, &state, &mut samples).await;
            stop_exchanges(
                &mut module,
                occ,
                &label,
                &state,
                &binding,
                &daemon,
                &mut samples,
            )
            .await;

            let kept_parts = kept_part_exchanges(&mut module, occ, &label, &daemon).await;

            scope_owner::clear_current_scope_owner(&owner);
            module.shutdown().await;
            samples.verify("chat-commands-v1");
            kept_parts.verify("kept-part-drop-v1");
        });
}

/// Deleting a kept part reaches the runner under the scope of the chat's current session, and
/// without one for a session that the chat has left. The runner's words go back unchanged.
async fn kept_part_exchanges(
    module: &mut ModuleHarness,
    occ: RouteHandle,
    label: &Value,
    daemon: &FakeSubcDaemon,
) -> Samples {
    let params = |session: &str| {
        json!({
            "session":{"runner":"broca","harness":"broca","session":session},
            "part":"part-example",
            "caller":{"app":"alfonso-ios","admission":"paired_device","device":"0123456789abcdef"},
        })
    };
    daemon.state.lock().unwrap().kept_part_replies = VecDeque::from([
        Some((FrameType::Response, json!({"result":{"dropped":true}}))),
        Some((FrameType::Response, json!({"result":{"dropped":false}}))),
        Some((FrameType::Response, json!({"result":{"dropped":true}}))),
        Some((
            FrameType::Error,
            json!({"code":"scope_owner_mismatch","message":"Another program owns this session."}),
        )),
        None,
    ]);
    let mut samples = Samples::new();
    for (name, session, expected) in [
        ("deleted", SESSION, json!({"dropped":true})),
        ("deleted-before", SESSION, json!({"dropped":false})),
        (
            "deleted-in-a-left-session",
            "ses_left_example",
            json!({"dropped":true}),
        ),
    ] {
        let reply = exchange(module, occ, label, kept_parts::OP, params(session)).await;
        assert_eq!(reply["reply"], expected, "{name}");
        samples.add(name, reply);
    }
    for (name, session, code) in [
        (
            "refused-by-the-runner",
            "ses_foreign_example",
            "scope_owner_mismatch",
        ),
        ("refused-no-answer", SESSION, "unavailable"),
    ] {
        let reply = exchange(module, occ, label, kept_parts::OP, params(session)).await;
        assert_eq!(reply["frame"], "error", "{name}");
        assert_eq!(reply["reply"]["code"], code, "{name}");
        samples.add(name, reply);
    }
    let calls = std::mem::take(&mut daemon.state.lock().unwrap().kept_part_drops);
    let routes: Vec<_> = calls
        .iter()
        .map(|(route, params)| {
            assert_eq!(params, &json!({"part":"part-example"}));
            (
                route["identity"]["session"].as_str().unwrap(),
                !route["scope"].is_null(),
            )
        })
        .collect();
    assert_eq!(
        routes,
        [
            (SESSION, true),
            (SESSION, true),
            ("ses_left_example", false),
            ("ses_foreign_example", false),
            (SESSION, true)
        ]
    );
    let mut without_device = params(SESSION);
    without_device["caller"]["device"] = json!("not hex");
    let mut without_part = params(SESSION);
    without_part["part"] = json!("");
    for (name, field, params) in [
        ("refused-empty-part", "part", without_part),
        ("refused-device", "caller.device", without_device),
    ] {
        let reply = exchange(module, occ, label, kept_parts::OP, params).await;
        assert_eq!(reply["reply"]["code"], "invalid_params", "{reply}");
        assert_eq!(reply["reply"]["detail"]["field"], field, "{reply}");
        samples.add(name, reply);
    }
    samples
}

async fn dnd_exchanges(
    module: &mut ModuleHarness,
    occ: RouteHandle,
    label: &Value,
    state: &CoreState,
    samples: &mut Samples,
) {
    let dnd_key = DndLayerKey::UserAgent(HEAD.into());
    let sleep_key = DndLayerKey::MoveHold(HEAD.into());
    let now = crate::now_ms() as i64;
    state
        .store
        .inbox_dnd_set_for(&sleep_key, None, now, MoveHoldOwner::Person)
        .unwrap()
        .unwrap();
    let layer = || {
        state
            .store
            .inbox_dnd_layers_for(HEAD)
            .unwrap()
            .into_iter()
            .find(|layer| layer.key == dnd_key)
    };
    let already_off = exchange(
        module,
        occ,
        label,
        "commands.preview",
        request(DND, json!({"until":"off"})),
    )
    .await;
    assert_eq!(already_off["reply"]["reason"], "already_off");
    assert_eq!(already_off["reply"]["available"], false);
    assert!(already_off["reply"].get("facts").is_none());
    let refused = exchange(
        module,
        occ,
        label,
        "commands.run",
        run_request(&already_off, "dnd-already-off"),
    )
    .await;
    assert_eq!(refused["reply"]["outcome"], NOT_APPLIED);
    samples.add("preview-dnd-already-off", already_off);
    samples.add("run-dnd-already-off", refused);

    let old = exchange(
        module,
        occ,
        label,
        "commands.preview",
        request(DND, json!({})),
    )
    .await;
    for (choice, args, preview_name, run_name) in [
        (
            "one_hour",
            json!({"until":"one_hour"}),
            "preview-dnd-hour",
            "run-dnd-hour",
        ),
        (
            "morning",
            json!({"until":"morning"}),
            "preview-dnd-morning",
            "run-dnd-morning",
        ),
        (
            "until_off",
            json!({}),
            "preview-dnd-default",
            "run-dnd-default",
        ),
        (
            "off",
            json!({"until":"off"}),
            "preview-dnd-off",
            "run-dnd-off",
        ),
    ] {
        let preview = exchange(module, occ, label, "commands.preview", request(DND, args)).await;
        assert_eq!(preview["reply"]["available"], true, "{preview}");
        let run = exchange(
            module,
            occ,
            label,
            "commands.run",
            run_request(&preview, run_name),
        )
        .await;
        assert_eq!(run["reply"]["outcome"], "applied", "{run}");
        match choice {
            "one_hour" => {
                let until = layer().unwrap().until_ms.unwrap();
                assert!((now + 3_600_000..=crate::now_ms() as i64 + 3_600_000).contains(&until));
                let stale = exchange(
                    module,
                    occ,
                    label,
                    "commands.run",
                    run_request(&old, "dnd-stale"),
                )
                .await;
                assert_eq!(stale["reply"]["outcome"], "preview_stale");
                assert_eq!(layer().unwrap().until_ms, Some(until));
                samples.add("run-stale-preview", stale);

                let mut conflict = run["request"]["params"].clone();
                conflict["caller"] = json!({"app":"phone","admission":"phone","device":"abcdef01"});
                let conflict = exchange(module, occ, label, "commands.run", conflict).await;
                assert_eq!(conflict["reply"]["outcome"], "request_conflict");
                samples.add("run-conflict", conflict);

                let subject: wire::Subject = serde_json::from_value(subject()).unwrap();
                let receipt = state
                    .store
                    .chat_command_receipt(&encoded(&subject), run_name)
                    .unwrap()
                    .unwrap();
                let body: Value = serde_json::from_str(&receipt.body).unwrap();
                assert_eq!(body["caller"], run["request"]["params"]["caller"]);
            }
            "morning" => {
                let until = layer().unwrap().until_ms.unwrap();
                let local = Local.timestamp_millis_opt(until).single().unwrap();
                assert_eq!((local.hour(), local.minute()), (8, 0));
                assert!(until > now);
                // Keep the next sample independent of the time left until morning.
                state
                    .store
                    .inbox_dnd_clear_for(&dnd_key, crate::now_ms() as i64, MoveHoldOwner::Person)
                    .unwrap();
            }
            "until_off" => {
                assert_eq!(layer().unwrap().until_ms, None);
                let already_on = exchange(
                    module,
                    occ,
                    label,
                    "commands.preview",
                    request(DND, json!({"until":"until_off"})),
                )
                .await;
                assert_eq!(already_on["reply"]["reason"], "already_on");
                assert_eq!(already_on["reply"]["available"], false);
                assert!(already_on["reply"].get("facts").is_none());
                let refused = exchange(
                    module,
                    occ,
                    label,
                    "commands.run",
                    run_request(&already_on, "dnd-already-on"),
                )
                .await;
                assert_eq!(refused["reply"]["outcome"], NOT_APPLIED);
                samples.add("preview-dnd-already-on", already_on);
                samples.add("run-dnd-already-on", refused);
            }
            "off" => assert!(layer().is_none_or(|layer| layer
                .until_ms
                .is_some_and(|until| until <= crate::now_ms() as i64))),
            _ => unreachable!(),
        }
        assert!(state
            .store
            .inbox_dnd_layers_for(HEAD)
            .unwrap()
            .iter()
            .any(|layer| layer.key == sleep_key));
        samples.add(preview_name, preview);
        samples.add(run_name, run);
    }
}

async fn stop_exchanges(
    module: &mut ModuleHarness,
    occ: RouteHandle,
    label: &Value,
    state: &CoreState,
    binding: &RunnerHeadBinding,
    daemon: &FakeSubcDaemon,
    samples: &mut Samples,
) {
    let observe = |observation| {
        assert!(state
            .store
            .record_runner_head_observation(binding, &observation)
            .unwrap())
    };
    observe(RunnerHeadObservation {
        busy: Some(false),
        ..Default::default()
    });
    let idle = exchange(
        module,
        occ,
        label,
        "commands.preview",
        request(STOP, json!({})),
    )
    .await;
    assert_eq!(idle["reply"]["reason"], "nothing_running", "{idle}");
    assert!(idle["reply"].get("facts").is_none());
    assert_eq!(daemon.state.lock().unwrap().describe_requests, 0);
    samples.add("preview-stop-idle", idle);
    observe(RunnerHeadObservation {
        busy: Some(true),
        current_run: Some("run_example".into()),
        ..Default::default()
    });
    daemon.set_describe_result(json!({"capabilities":[]}));
    let unsupported = exchange(
        module,
        occ,
        label,
        "commands.preview",
        request(STOP, json!({})),
    )
    .await;
    assert_eq!(
        unsupported["reply"]["reason"], "not_supported_here",
        "{unsupported}"
    );
    assert_eq!(unsupported["reply"]["available"], false);
    let not_sent = exchange(
        module,
        occ,
        label,
        "commands.run",
        run_request(&unsupported, "stop-unsupported"),
    )
    .await;
    assert_eq!(not_sent["reply"]["outcome"], "preview_stale");
    assert!(daemon.state.lock().unwrap().stop_all_calls.is_empty());
    samples.add("preview-stop-unsupported", unsupported);
    samples.add("run-stop-unsupported", not_sent);

    daemon.state.lock().unwrap().describe_script.push_back((
        FrameType::Error,
        json!({"code":"unavailable","message":"Example runner unavailable"}),
    ));
    let unavailable = exchange(
        module,
        occ,
        label,
        "commands.preview",
        request(STOP, json!({})),
    )
    .await;
    assert_eq!(unavailable["reply"]["reason"], "program_not_answering");
    samples.add("preview-stop-runner-unreachable", unavailable);
    daemon.set_describe_result(json!({"capabilities":["stop_all"]}));

    let preview = exchange(
        module,
        occ,
        label,
        "commands.preview",
        request(STOP, json!({})),
    )
    .await;
    assert_eq!(preview["reply"]["available"], true, "{preview}");
    let facts = preview["reply"]["facts"].as_array().unwrap();
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0]["label"], words::REPLIES);
    assert_eq!(facts[0]["value"].as_f64(), Some(1.0));
    let params = run_request(&preview, "stop-1");
    let runner_reply = json!({"result":{
        "providers":[{"provider":"example-provider","outcome":"answered","items":[
            {"kind":"worker","label":"Example worker","outcome":"paused"},
            {"kind":"review","label":"Example review","outcome":"could_not_stop","reason":"Example refusal"}
        ]}],
        "runner":{"items":[{"kind":"turn","label":"Example reply","outcome":"stopped"}]}
    }});
    daemon.state.lock().unwrap().stop_all_replies.extend([
        Some((FrameType::Response, runner_reply.clone())),
        None,
        Some((FrameType::Response, runner_reply.clone())),
        Some((
            FrameType::Error,
            json!({"code":"stop_all_turn_not_ended","message":"Example reply is still ending"}),
        )),
        Some((
            FrameType::Response,
            json!({"result":{
                "providers":[{"provider":"example-provider","outcome":"not_declared"}],
                "runner":{"items":[]}
            }}),
        )),
    ]);
    let stop = exchange(module, occ, label, "commands.run", params.clone()).await;
    assert_eq!(stop["reply"]["outcome"], "stop_incomplete", "{stop}");
    assert_eq!(
        stop["reply"]["facts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|fact| fact["value"].as_f64().unwrap())
            .collect::<Vec<_>>(),
        [1.0, 1.0, 1.0]
    );
    let repeat = exchange(module, occ, label, "commands.run", params).await;
    assert_eq!(stop, repeat);
    assert_eq!(
        daemon.state.lock().unwrap().stop_all_calls,
        vec![json!({"request_id":"stop-1"})]
    );
    samples.add("run-stop", stop);
    samples.add("preview-stop-running", preview.clone());

    let late = run_request(&preview, "stop-loss");
    let missing = exchange(module, occ, label, "commands.run", late.clone()).await;
    assert_eq!(missing["reply"]["outcome"], "outcome_unknown", "{missing}");
    let recovered = exchange(module, occ, label, "commands.run", late).await;
    assert_eq!(
        recovered["reply"]["outcome"], "stop_incomplete",
        "{recovered}"
    );
    assert_eq!(
        daemon.state.lock().unwrap().stop_all_calls,
        vec![
            json!({"request_id":"stop-1"}),
            json!({"request_id":"stop-loss"}),
            json!({"request_id":"stop-loss"})
        ]
    );
    samples.add("run-stop-lost-answer", missing);
    samples.add("run-stop-recovered", recovered);

    observe(RunnerHeadObservation::default());
    let unknown = exchange(
        module,
        occ,
        label,
        "commands.preview",
        request(STOP, json!({})),
    )
    .await;
    assert_eq!(unknown["reply"]["available"], true, "{unknown}");
    assert_eq!(unknown["reply"]["facts"][0]["state"], "unavailable");
    samples.add("preview-stop-reply-unavailable", unknown);

    observe(RunnerHeadObservation {
        busy: Some(false),
        paused_run: Some(RunnerHeadPause {
            run_id: "run_example_paused".into(),
            waiting_send: None,
            reason: "account_limit".into(),
            since_ms: 4,
            next_ms: None,
        }),
        ..Default::default()
    });
    let paused = exchange(
        module,
        occ,
        label,
        "commands.preview",
        request(STOP, json!({})),
    )
    .await;
    assert_eq!(paused["reply"]["available"], true, "{paused}");
    assert_eq!(paused["reply"]["facts"][0]["state"], "paused");
    let params = run_request(&paused, "stop-turn-not-ended");
    samples.add("preview-stop-reply-paused", paused);
    let transient = exchange(module, occ, label, "commands.run", params.clone()).await;
    assert_eq!(
        transient["reply"]["outcome"], "stop_all_turn_not_ended",
        "{transient}"
    );
    observe(RunnerHeadObservation {
        busy: Some(false),
        ..Default::default()
    });
    let retry = exchange(module, occ, label, "commands.run", params).await;
    assert_eq!(retry["reply"]["outcome"], "applied", "{retry}");
    assert!(retry["reply"].get("facts").is_none());
    assert_eq!(
        &daemon.state.lock().unwrap().stop_all_calls[3..],
        vec![
            json!({"request_id":"stop-turn-not-ended","run_id":"run_example_paused"}),
            json!({"request_id":"stop-turn-not-ended"})
        ]
    );
    samples.add("run-stop-turn-not-ended", transient);
    samples.add("run-stop-turn-not-ended-retry", retry);
    assert_eq!(
        daemon.state.lock().unwrap().describe_requests,
        5,
        "runs must not describe the runner again"
    );
}
