use super::*;
use prefrontal_core::rooms::BoardStateInput;

#[test]
fn module_sidekick_is_not_agent_work_or_a_board_item_or_stall() {
    let dir = crate::ScratchDir::new("module-sidekick-invisibility");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "module-sidekick",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let agent = "agent_aaaaaaaa";
    let session = "agent-session";
    store
        .register_inbox_test_head(agent, "opencode", session)
        .unwrap();
    let board = |now| {
        store
            .board_agent_state(
                agent,
                &BoardStateInput {
                    now: Some(now),
                    ..Default::default()
                },
            )
            .unwrap()
    };
    let list = || {
        store
            .work_list_page(
                crate::work_list::Query {
                    directory: "/project",
                    session: Some(session),
                    campaign: None,
                    waiting: false,
                    blocked: None,
                    updated_since: None,
                },
                None,
            )
            .unwrap()
    };
    let now = 86_400_000;
    store
        .record_agent_sidekick_work("sk_agent_control", agent, "control", 100)
        .unwrap();
    store.scan_owned_execution_stalls(now).unwrap();
    let before_board = serde_json::to_value(board(now)).unwrap();
    let before_list = serde_json::to_value(list()).unwrap();
    store
        .record_module_sidekick_request(
            "sk_module",
            ModuleSidekickCaller {
                module_id: "foreign-owner",
                session,
                placement: &prefrontal_core::manager::substrate::WorkerPlacement::new(
                    "thalamus-harness",
                    Some("opencode"),
                ),
                project_id: None,
            },
            "module-only-title",
            None,
            "[]",
            100,
        )
        .unwrap();
    store
        .bind_agent_sidekick_task_session("sk_module", 1, "module-lane", "null")
        .unwrap();
    assert_eq!(store.agent_sidekick_sessions("sk_module").unwrap().len(), 1);
    let facts = store.attribution_read(0, 100).unwrap().facts;
    let lane = facts
        .iter()
        .find(|fact| fact.workload == "sidekick")
        .unwrap();
    assert_eq!(lane.alfonso, None);
    assert_eq!(lane.task.as_deref(), Some("foreign-owner.sidekick"));
    assert_eq!(lane.project_id, None);
    assert_eq!(
        lane.parent,
        Some(crate::attribution::session_subject(
            "thalamus-harness",
            "opencode",
            session
        ))
    );
    store.scan_owned_execution_stalls(now).unwrap();
    assert!(store
        .owned_execution_stalls_for_ids(&["sk_module".into()])
        .unwrap()
        .is_empty());
    let work = store.agent_details_work(agent, None, 10).unwrap();
    assert!(work.iter().any(|item| item.id == "sk_agent_control"));
    assert!(work.iter().all(|item| item.id != "sk_module"));
    let mut requested = work
        .into_iter()
        .find(|item| item.id == "sk_agent_control")
        .unwrap();
    requested.id = "sk_module".into();
    assert!(store.agent_details_executions(&[requested]).unwrap()[0].is_empty());
    assert_eq!(serde_json::to_value(list()).unwrap(), before_list);
    assert_eq!(serde_json::to_value(board(now)).unwrap(), before_board);
}
