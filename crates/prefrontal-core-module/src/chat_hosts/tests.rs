use std::{future, path::PathBuf};

use super::*;

const BROCA_READY: &str =
    include_str!("../../../../test-vectors/broca-one-harness-1203/role-describe-serves.json");
const THALAMUS_MOVES: &str = include_str!(
    "../../../../test-vectors/thalamus-sealed-history-describe-v5.5/with-sealed-history.json"
);

macro_rules! serves {
    ($name:literal) => {
        include_str!(concat!(
            "../../../../test-vectors/thalamus-serves-v4/",
            $name,
            ".json"
        ))
    };
}

fn runner(module: &str, harnesses: &[&str]) -> Value {
    json!({"module_id":module, "role_declarations":{"routing/v1":{"runner":{"harnesses":harnesses}}}})
}

fn catalog() -> [Value; 2] {
    [
        runner(
            "thalamus-harness",
            &["antigravity", "claude-code", "opencode2", "pi"],
        ),
        runner("broca", &["broca"]),
    ]
}

fn thalamus(serves: &str) -> Value {
    let mut reply: Value = serde_json::from_str(THALAMUS_MOVES).unwrap();
    reply["serves"] = serde_json::from_str(serves).unwrap();
    reply
}

fn broca() -> Value {
    serde_json::from_str(BROCA_READY).unwrap()
}

fn host<'a>(reply: &'a Value, harness: &str) -> &'a Value {
    reply["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["harness"] == harness)
        .unwrap_or_else(|| panic!("{harness} missing from {reply}"))
}

async fn with_answers(broca: Option<Value>, thalamus: Option<Value>) -> Value {
    read(&catalog(), |runner, bind| {
        future::ready(match runner.as_str() {
            "broca" => {
                assert_eq!(bind, "broca");
                broca.clone()
            }
            "thalamus-harness" => {
                assert_eq!(bind, "opencode2");
                thalamus.clone()
            }
            _ => panic!("unregistered runner {runner}"),
        })
    })
    .await
}

async fn check_state(sample: &str, harness: &str, expected: &str) {
    let result = with_answers(Some(broca()), Some(thalamus(sample))).await;
    assert_eq!(host(&result, harness)["state"], expected);
}

#[tokio::test]
async fn ready_includes_nonempty_lists_and_lazy_harnesses() {
    let result = with_answers(
        Some(broca()),
        Some(thalamus(serves!("empty-without-a-reason"))),
    )
    .await;
    for harness in ["broca", "claude-code", "pi"] {
        assert_eq!(host(&result, harness)["state"], "ready");
    }
    let mut lazy_open_code = thalamus(serves!("empty-without-a-reason"));
    lazy_open_code["serves"]["absent"]
        .as_object_mut()
        .unwrap()
        .remove("opencode2");
    let result = with_answers(None, Some(lazy_open_code)).await;
    assert_eq!(host(&result, "opencode2")["state"], "ready");
}

#[tokio::test]
async fn not_installed_is_read_for_each_harness() {
    check_state(serves!("not-installed"), "pi", "not_installed").await;
    check_state(
        serves!("serves-without-program"),
        "claude-code",
        "not_installed",
    )
    .await;
}

#[tokio::test]
async fn switched_off_takes_precedence_over_a_lazy_list() {
    check_state(
        serves!("empty-without-a-reason"),
        "opencode2",
        "switched_off",
    )
    .await;
}

#[tokio::test]
async fn broken_is_passed_through() {
    check_state(serves!("broken"), "pi", "broken").await;
    check_state(
        serves!("serves-with-broken-program"),
        "claude-code",
        "broken",
    )
    .await;
}

#[tokio::test]
async fn not_allowed_and_a_future_reason_are_passed_through() {
    check_state(serves!("not-allowed"), "pi", "not_allowed").await;
    let mut future = thalamus(serves!("not-allowed"));
    future["serves"]["absent"]["pi"] = json!("updating");
    let result = with_answers(None, Some(future)).await;
    assert_eq!(host(&result, "pi")["state"], "updating");
}

fn legacy_claude() -> Value {
    let mut describe = thalamus(serves!("serves-without-program"));
    describe["serves"].as_object_mut().unwrap().remove("absent");
    describe
}

#[tokio::test]
async fn no_models_when_an_older_claude_has_no_reason() {
    let result = with_answers(None, Some(legacy_claude())).await;
    assert_eq!(host(&result, "claude-code")["state"], "no_models");
}

#[tokio::test]
async fn not_answering_when_one_harness_list_is_not_known_yet() {
    check_state(serves!("not-known-yet"), "pi", "not_answering").await;
    check_state(serves!("not-known-yet"), "claude-code", "ready").await;
}

#[tokio::test]
async fn model_runner_without_declared_harnesses_uses_entries() {
    let catalog = [json!({"module_id":"broca", "role_declarations":{"routing/v1":{"runner":{}}}})];
    let mut description = broca();
    let entries = description["serves"]
        .as_object_mut()
        .unwrap()
        .remove("harnesses")
        .unwrap();
    description["serves"]["entries"] = entries["broca"].clone();
    for expected in ["ready", "no_models", "not_answering"] {
        let reply = read(&catalog, |runner, bind| {
            assert_eq!(runner, "broca");
            assert_eq!(bind, "broca");
            future::ready(Some(description.clone()))
        })
        .await;
        assert_eq!(host(&reply, "broca")["state"], expected);
        if expected == "ready" {
            description["serves"]["entries"] = json!([]);
        } else {
            description["serves"]
                .as_object_mut()
                .unwrap()
                .remove("entries");
        }
    }
}

fn broca_movable() -> Value {
    let mut reply = broca();
    reply["harness_move"] = json!({
        "format":"harness-move/v1", "exports":["broca"], "imports":["broca"], "within":[]
    });
    reply
}

#[tokio::test]
async fn both_kinds_of_switch_need_the_declared_pair() {
    let source = thalamus(serves!("not-installed"));
    let result = with_answers(Some(broca_movable()), Some(source.clone())).await;
    for harness in ["broca", "opencode2", "claude-code", "pi"] {
        assert_eq!(host(&result, harness)["can_leave"], true);
    }
    let result = with_answers(Some(broca()), Some(source.clone())).await;
    assert_eq!(
        host(&result, "pi")["can_leave"],
        false,
        "Broca can't import Pi's package"
    );
    assert_eq!(
        host(&result, "opencode2")["can_leave"],
        true,
        "within Thalamus"
    );

    let result = read(&catalog()[..1], |_, _| future::ready(Some(source.clone()))).await;
    assert_eq!(
        host(&result, "pi")["can_leave"],
        false,
        "the other runner isn't registered"
    );
    let mut no_export = source;
    no_export["harness_move"]["exports"] = json!([]);
    let result = with_answers(None, Some(no_export)).await;
    assert_eq!(
        host(&result, "pi")["can_leave"],
        false,
        "the silent runner can't change this answer"
    );
}

async fn silent_runners(both: bool) -> Value {
    read(&catalog(), |runner, _| async move {
        if both || runner == "broca" {
            future::pending::<Option<Value>>().await
        } else {
            Some(thalamus(serves!("not-installed")))
        }
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn both_silent_runners_share_one_deadline() {
    let start = tokio::time::Instant::now();
    let result = silent_runners(true).await;
    assert!((RUNNER_WAIT..RUNNER_WAIT + Duration::from_millis(50)).contains(&start.elapsed()));
    assert_eq!(result["hosts"].as_array().unwrap().len(), 4);
    for row in result["hosts"].as_array().unwrap() {
        assert_eq!(row["state"], "not_answering");
        assert!(row.get("can_leave").is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn a_silent_runner_does_not_spoil_other_rows() {
    let result = silent_runners(false).await;
    assert_eq!(host(&result, "broca")["state"], "not_answering");
    assert_eq!(host(&result, "claude-code")["state"], "ready");
    assert_eq!(host(&result, "opencode2")["can_leave"], true);
    assert!(
        host(&result, "pi").get("can_leave").is_none(),
        "Broca's import decision is unknown"
    );
}

async fn no_runners() -> Value {
    read(
        &[json!({"module_id":"broca", "role_declarations":{"routing/v1":{"consumers":[]}}})],
        |_, _| async {
            panic!("a module without a runner slot must not be asked");
        },
    )
    .await
}

#[tokio::test]
async fn no_runner_registered_yields_an_empty_list_without_asking() {
    assert_eq!(no_runners().await, json!({"hosts":[]}));
}

#[tokio::test]
async fn chat_start_flags_and_rows_match_the_request_parsers() {
    let result = with_answers(Some(broca()), Some(thalamus(serves!("not-installed")))).await;
    let hosts = result["hosts"].as_array().unwrap();
    assert_eq!(
        hosts
            .iter()
            .map(|row| row["harness"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["broca", "opencode2", "claude-code", "pi"]
    );
    for module in &catalog() {
        let runner = module["module_id"].as_str().unwrap();
        for harness in module["role_declarations"]["routing/v1"]["runner"]["harnesses"]
            .as_array()
            .unwrap()
        {
            let harness = harness.as_str().unwrap();
            let can_hire =
                HireHarness::parse(harness).is_some_and(|host| host.runner_module() == runner);
            let can_open = crate::app_operation::quick_sessions::host(runner, harness).is_ok();
            if can_hire || can_open {
                let row = host(&result, harness);
                assert_eq!(row["runner"], runner);
                assert_eq!(row["hire"], can_hire);
                assert_eq!(row["quick_session"], can_open);
            } else {
                assert!(hosts.iter().all(|row| row["harness"] != harness));
            }
        }
    }
    assert_eq!(host(&result, "pi")["hire"], false);
    assert_eq!(host(&result, "pi")["quick_session"], true);
}

#[test]
fn chat_hosts_is_a_fresh_read_for_the_local_and_paired_apps_only() {
    use crate::{bind_identity_tests::session_state_fixture, RouteBindRequest, RouteHandle};
    use prefrontal_core_module::test_runtime::broca::daemon::FakeSubcDaemon;
    use subc_client_rs::test_support::ModuleHarness;
    use subc_protocol::{scope::ScopeKind, Principal};

    let daemon = FakeSubcDaemon::start("chat-hosts", Vec::new());
    daemon.set_pool_declaration(Some(json!({"harnesses":["broca"]})));
    daemon.set_describe_result(broca());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (handler, head) = session_state_fixture("opencode2", true).await;
        std::fs::copy(
            daemon.connection_file(),
            handler.state().unwrap().manager.connection_file(),
        )
        .unwrap();
        let mut module = ModuleHarness::start(|_| handler, []).await;
        let local =
            operator_app_authority::desktop_bind_request(45, "ck-desktop", "ckdesk-install");
        let bind = |channel, harness, session, principal| {
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new(harness, session),
            )
            .with_principal(principal)
        };
        let paired = |channel, harness| {
            bind(
                channel,
                harness,
                "installation",
                Principal::Reserved {
                    module_id: "callosum".into(),
                },
            )
        };
        let head_scope = head.scope.unwrap();
        let mut worker_scope = head_scope.clone();
        worker_scope.kind = ScopeKind::Worker;
        let routes = [
            (local, Some("ready")),
            (paired(46, "fed-phone:phone"), Some("no_models")),
            (paired(47, "fed-app:desktop"), Some("ready")),
            (paired(48, "fed-computer:peer"), None),
            (
                bind(49, "opencode2", "ses_caller", Principal::Direct).with_scope(head_scope),
                None,
            ),
            (
                bind(50, "opencode2", "ses_worker", Principal::Direct).with_scope(worker_scope),
                None,
            ),
        ];
        let mut describe_count = 0;
        for (bind, allowed) in routes {
            let route = module.bind_route(bind).await;
            let corr = module
                .send_request(route, br#"{"method":"chat.hosts","params":{}}"#.to_vec())
                .await;
            let reply: Value =
                serde_json::from_slice(&module.read_reply(route, corr).await.body).unwrap();
            if let Some(expected) = allowed {
                assert_eq!(
                    host(&reply["result"], "broca")["state"],
                    expected,
                    "{reply}"
                );
                describe_count += 1;
                let mut next = broca();
                if expected == "ready" {
                    next["serves"]["harnesses"]["broca"] = json!([]);
                }
                daemon.set_describe_result(next);
            } else {
                assert!(
                    reply.get("result").is_none() && reply["code"].is_string(),
                    "{reply}"
                );
            }
            assert_eq!(
                daemon.state.lock().unwrap().describe_params,
                vec![json!({"serves":true}); describe_count]
            );
        }
        module.shutdown().await;
    });
}

#[tokio::test(start_paused = true)]
async fn chat_hosts_reply_vectors() {
    let mut all_ready = thalamus(serves!("serves-with-program"));
    for harness in ["opencode2", "pi"] {
        all_ready["serves"]["absent"]
            .as_object_mut()
            .unwrap()
            .remove(harness);
    }
    let all_ready = with_answers(Some(broca_movable()), Some(all_ready)).await;
    assert!(all_ready["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["state"] == "ready"));

    let states = [
        with_answers(
            Some(broca_movable()),
            Some(thalamus(serves!("not-installed"))),
        )
        .await,
        with_answers(Some(broca_movable()), Some(thalamus(serves!("broken")))).await,
        with_answers(
            Some(broca_movable()),
            Some(thalamus(serves!("not-allowed"))),
        )
        .await,
        with_answers(Some(broca_movable()), Some(legacy_claude())).await,
        with_answers(
            Some(broca_movable()),
            Some(thalamus(serves!("not-known-yet"))),
        )
        .await,
    ];
    for (state, harness, expected) in [
        (0, "broca", "ready"),
        (0, "opencode2", "switched_off"),
        (0, "pi", "not_installed"),
        (1, "pi", "broken"),
        (2, "pi", "not_allowed"),
        (3, "claude-code", "no_models"),
        (4, "pi", "not_answering"),
    ] {
        assert_eq!(host(&states[state], harness)["state"], expected);
    }

    let output = std::env::var_os("CHAT_HOSTS_VECTOR_OUTPUT").map(PathBuf::from);
    let reference =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/chat-hosts-v1");
    if let Some(output) = &output {
        std::fs::create_dir_all(output).unwrap();
    }
    for (name, body) in [
        ("all-ready.json", all_ready),
        ("new-computer.json", no_runners().await),
        ("one-of-each-state.json", json!(states)),
        ("runner-not-answering.json", silent_runners(false).await),
    ] {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&body).unwrap());
        if let Some(output) = &output {
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(reference.join(name)).unwrap(),
                bytes,
                "{name}"
            );
        }
    }
}
