use prefrontal_base::persona::role::contract::workers::ResultChannel;
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_test_support::ScratchDir;

use super::*;
use crate::sidekick::{lanes::LaneSession, task_role_pin::CallPinGuard, worker_role};
use crate::worker_role_acceptance::{
    assert_material, assert_tools,
    catalog::{check_install, Wire, READER},
    parity_template, provider, Mode,
};

#[tokio::test]
async fn worker_role_acceptance_reader_lanes_deliver_exact_grants_and_sections() {
    for placement in [
        WorkerPlacement::default(),
        WorkerPlacement::new("thalamus-harness", Some("opencode2")),
    ] {
        for runner_submit in [false, true] {
            let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "answer");
            let mut description = plans_description();
            if runner_submit {
                description["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("structured_output"));
            }
            *event.description.lock().unwrap() = description;
            let router = Arc::new(BackendRouting {
                placement: Some(placement.clone()),
                ..Default::default()
            });
            let rt = routed_manager(&event, router);
            rt.work
                .set_worker_runner_for_test(event.placed_consumer(placement.clone()));
            let root = rt.core_ctx.project_root.clone();
            let scratch = ScratchDir::new("worker-role-reader");
            let mut wire = Wire::default();
            let pin = wire.worker("@example/reader-parity", READER, &parity_template(READER));
            wire.set_install("reader-parity", std::slice::from_ref(&pin));
            let consumer = Arc::new(wire).attach(&rt, &scratch);
            assert_eq!(check_install(&consumer, &[pin]).await.unwrap()["ok"], true);
            let follower =
                tokio::spawn(
                    async move { consumer.follow_install_roles(&Default::default()).await },
                );

            let mut tasks = repository_lane_tasks().to_vec();
            tasks.push(review_task());
            let (call, stop) = backend_call(&rt, root.clone(), tasks.clone());
            bind_caller_scope(&rt, &call.caller_session);
            let guard = CallPinGuard::new(call.request_id.clone());
            worker_role::admit(
                &rt.persona,
                &rt.store,
                None,
                &guard,
                crate::catalog_consumer::LOAD_BUDGET,
            )
            .await
            .unwrap();
            let backend = BrocaLanesBackend::new(
                rt.clone(),
                &call,
                call.request_id.clone(),
                ToolModules::Fixed(vec![provider::module()]),
                stop,
            );

            for (position, task) in tasks.iter().enumerate() {
                let lane = task.lane();
                let role = lane.role();
                let mode = match (lane, runner_submit) {
                    (Lane::Review, _) => Mode::Text,
                    (_, false) => Mode::Submit,
                    (_, true) => Mode::SubmitResult,
                };
                let slot = Slot {
                    task: position + 1,
                    lane,
                    group: (lane == Lane::Review).then_some(1),
                };
                let route = backend.select_route(slot, Vec::new()).await.unwrap();
                let mut session = backend
                    .open(SessionKind { slot, attempt: 1 }, &route, root.clone())
                    .await
                    .unwrap_or_else(|error| {
                        panic!("{role} ({mode:?}): {}: {}", error.code, error.message)
                    });
                session.send("Read the evidence".into()).await.unwrap();
                let requests = event.requests.lock().unwrap();
                let sends = requests
                    .iter()
                    .filter(|r| r["method"] == "session.send")
                    .collect::<Vec<_>>();
                assert_eq!(sends.len(), position + 1, "{role}");
                let send = &sends[position]["params"];
                let plan = &send["plan"];
                let text_items = plan["system_text_items"].as_array().unwrap();
                assert_eq!(text_items.len(), 1, "{role}");
                let text = rt
                    .sidekick_lane_catalog(
                        &session.session_id,
                        &json!({"params": {}, "system_text":{
                            "preset":text_items[0]["preset"], "params":text_items[0]["params"],
                        }}),
                    )
                    .unwrap()
                    .unwrap();
                assert_material(
                    text["system_text"]["text"].as_str().unwrap(),
                    role,
                    &placement.harness,
                    mode,
                );
                let mut names = Vec::new();
                for item in plan["tool_items"].as_array().unwrap() {
                    let request = json!({"preset":item["preset"], "params":item["params"]});
                    let catalog = match item["provider"].as_str().unwrap() {
                        provider::MODULE => provider::catalog(&request),
                        prefrontal_core::MODULE_ID => rt
                            .sidekick_lane_catalog(&session.session_id, &request)
                            .unwrap()
                            .unwrap(),
                        other => panic!("undeclared provider in {role} plan: {other}"),
                    };
                    names.extend(
                        catalog["tools"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|t| t["name"].as_str().unwrap().to_owned()),
                    );
                }
                let submit = send["structured_output"]["mode"] == "submit_tool";
                assert_eq!(submit, matches!(mode, Mode::SubmitResult), "{role}");
                if submit {
                    names.push("submit_result".into());
                }
                assert_tools(names.iter().map(String::as_str), role, mode);
            }

            // Explore uses scoped repository tools rather than a nested model session.
            // Exercise the reader's text rendering path with the same admitted package.
            let role = worker_role::launch_for_call(&rt.persona, None, &call.request_id)
                .unwrap()
                .unwrap();
            let fixture = provider::panelist();
            let rendered = role
                .render(
                    "sidekick.reader",
                    ResultChannel::Text,
                    &json!({"harness":{"id":placement.harness}}),
                    None,
                    |tag| {
                        fixture
                            .manifest
                            .tools
                            .iter()
                            .filter(|tool| tool.capabilities.iter().any(|cap| cap == tag))
                            .map(|tool| (tool.name.clone(), ()))
                            .collect()
                    },
                    |_| (),
                )
                .unwrap();
            assert_material(
                rendered.material.fixed_prefix(),
                "sidekick.reader",
                &placement.harness,
                Mode::Text,
            );
            assert_tools(
                rendered.tools.keys().map(String::as_str),
                "sidekick.reader",
                Mode::Text,
            );
            follower.abort();
            assert!(follower.await.unwrap_err().is_cancelled());
        }
    }
}

/// On 29 December 2026 two lookups lost their finished steps, because the first read of the
/// installed roles took longer than ten seconds after a restart.
#[tokio::test]
async fn a_lookup_that_goes_on_after_a_restart_waits_for_its_role() {
    use crate::catalog_consumer::LOAD_BUDGET;
    use crate::manager_runtime::sidekick_lanes_runtime::role_wait::role_wait;

    assert_eq!(role_wait(false), LOAD_BUDGET);
    assert!(role_wait(true) > 10 * LOAD_BUDGET);

    let event = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "answer");
    let rt = routed_manager(&event, Arc::new(BackendRouting::default()));
    let scratch = ScratchDir::new("worker-role-late");
    let mut wire = Wire::default();
    let pin = wire.worker("@example/reader-late", READER, &parity_template(READER));
    wire.set_install("reader-late", std::slice::from_ref(&pin));
    let consumer = Arc::new(wire).attach(&rt, &scratch);

    let guard = CallPinGuard::new("call_unread");
    let refused = worker_role::admit(
        &rt.persona,
        &rt.store,
        None,
        &guard,
        std::time::Duration::from_millis(20),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "catalog_roles_unavailable");

    let waiting = {
        let rt = rt.clone();
        tokio::spawn(async move {
            let guard = CallPinGuard::new("call_goes_on");
            worker_role::admit(&rt.persona, &rt.store, None, &guard, role_wait(true)).await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!waiting.is_finished());
    assert_eq!(check_install(&consumer, &[pin]).await.unwrap()["ok"], true);
    let follower =
        tokio::spawn(async move { consumer.follow_install_roles(&Default::default()).await });
    waiting.await.unwrap().unwrap();
    follower.abort();
}
