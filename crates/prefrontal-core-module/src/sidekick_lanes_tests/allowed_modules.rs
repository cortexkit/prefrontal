//! The hooks of allowed modules in sidekick sessions.

use super::*;
use crate::module_hook_fixture::{
    allow, assert_guarded, list, runs_hooks, GUARD, NEEDED_GROUP, NEEDY, SILENT,
};
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca;

struct OneTask {
    manager: Arc<ManagerRuntime>,
    runner: Arc<EventBroca>,
    backend: BrocaLanesBackend,
    slot: Slot,
    _pin: crate::sidekick::task_role_pin::CallPinGuard,
}

/// One task of `lane` on a runner that runs every hook.
fn lane(lane: Lane, extra: &[Value]) -> OneTask {
    let runner = sidekick_event_runner(Duration::ZERO, Duration::ZERO, r#"{"flags":[]}"#);
    let mut description = plans_description();
    runs_hooks(&mut description);
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .extend([json!("app_readers"), json!("no_tools")]);
    *runner.description.lock().unwrap() = description;
    let manager = runner.runtime();
    let task = match lane {
        Lane::Review => json!({"review":"HEAD"}),
        Lane::Map => json!({"map":"the send"}),
        Lane::Explore => json!({"explore":"read"}),
    };
    let (call, stop) = backend_call(
        &manager,
        manager.core_ctx.project_root.clone(),
        vec![serde_json::from_value(task).unwrap()],
    );
    bind_caller_scope(&manager, &call.caller_session);
    let mut modules = reader_modules(false, false);
    modules.extend_from_slice(extra);
    let backend = BrocaLanesBackend::new(
        manager.clone(),
        &call,
        call.request_id.clone(),
        ToolModules::Fixed(modules),
        stop,
    );
    let slot = Slot {
        task: 1,
        lane,
        group: (lane == Lane::Review).then_some(1),
    };
    OneTask {
        manager,
        runner,
        backend,
        slot,
        _pin: crate::sidekick::task_role_pin::CallPinGuard::new(call.request_id.clone()),
    }
}

impl OneTask {
    async fn open(&self) -> Result<BrocaSession, StageError> {
        let kind = SessionKind {
            slot: self.slot,
            attempt: 1,
        };
        let root = self.manager.core_ctx.project_root.clone();
        self.backend.open(kind, &test_route(None), root, None).await
    }

    fn sends(&self) -> Vec<Value> {
        self.runner
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == "session.send")
            .map(|request| request["params"].clone())
            .collect()
    }
}

fn message(error: &StageError) -> String {
    format!("{}: {}", error.code, error.message)
}

const LANES: [Lane; 3] = [Lane::Map, Lane::Explore, Lane::Review];

#[tokio::test]
async fn every_sidekick_lane_has_the_hooks_of_an_allowed_module() {
    for kind in LANES {
        let lane = lane(kind, &[]);
        allow(&lane.manager, GUARD);
        list(&lane.manager, &[(GUARD, "running")], &[]);
        let mut session = lane
            .open()
            .await
            .unwrap_or_else(|error| panic!("{}", message(&error)));
        assert!(
            session.scope.is_some(),
            "{kind:?} asks the module under its own scope"
        );
        assert!(!session.review_plan_is_optional);
        let _ = session.send("Read this".into()).await;
        let send = lane.sends().remove(0);
        assert_guarded(&send["plan"]);
        // No app server is listed, and the review has its plan all the same.
        assert!(send["plan"].get("readers").is_none(), "{send}");
        assert!(send.get("system").is_none(), "{send}");
    }
}

#[tokio::test]
async fn without_a_yes_a_sidekick_lane_is_opened_as_without_the_module() {
    for kind in LANES {
        let mut plans = Vec::new();
        for listed in [false, true] {
            // Nothing is listed for the first one, so asking the service fails it.
            let lane = lane(kind, &[]);
            if listed {
                list(&lane.manager, &[(GUARD, "running")], &[]);
            }
            let session = lane
                .open()
                .await
                .unwrap_or_else(|error| panic!("{}", message(&error)));
            assert_eq!(session.scope.is_some(), kind != Lane::Review);
            plans.push(session.plan.as_ref().map(|plan| plan.value.to_string()));
        }
        assert_eq!(plans[0], plans[1], "{kind:?}");
        assert_eq!(plans[0].is_some(), kind != Lane::Review);
        assert!(!plans[0]
            .as_deref()
            .unwrap_or_default()
            .contains("user_grants"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_sidekick_does_not_start_without_an_allowed_module_that_chats_wait_for() {
    for kind in LANES {
        let lane = lane(kind, &[]);
        allow(&lane.manager, SILENT);
        list(&lane.manager, &[(SILENT, "running")], &[]);
        let Err(refused) = lane.open().await else {
            panic!("{kind:?} must not open without the module");
        };
        assert_eq!(refused.code, "lane_plan_unavailable");
        assert!(refused.message.contains(SILENT), "{}", refused.message);
        assert!(lane.sends().is_empty());

        // The person stopped it, and that was their decision.
        list(&lane.manager, &[(SILENT, "disabled")], &[]);
        let session = lane
            .open()
            .await
            .unwrap_or_else(|error| panic!("{}", message(&error)));
        assert_eq!(session.scope.is_some(), kind != Lane::Review);
    }
}

#[tokio::test]
async fn a_sidekick_does_not_start_on_a_runner_without_a_group_that_a_module_needs() {
    for kind in LANES {
        let lane = lane(kind, &[]);
        allow(&lane.manager, NEEDY);
        list(&lane.manager, &[(NEEDY, "running")], &[]);
        let Err(refused) = lane.open().await else {
            panic!("{kind:?} must not open on this runner");
        };
        assert_eq!(refused.code, "lane_plan_unavailable");
        assert!(refused.message.contains(NEEDY), "{}", refused.message);
        assert!(lane.sends().is_empty());
    }
    for kind in LANES {
        let lane = lane(kind, &[]);
        lane.runner.description.lock().unwrap()["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!(NEEDED_GROUP));
        allow(&lane.manager, NEEDY);
        list(&lane.manager, &[(NEEDY, "running")], &[]);
        let session = lane
            .open()
            .await
            .unwrap_or_else(|error| panic!("{}", message(&error)));
        let plan = &session.plan.as_ref().unwrap().value;
        assert_eq!(plan["step_transform_items"][0]["provider"], NEEDY);
    }
}

#[tokio::test]
async fn a_refused_review_plan_is_not_sent_again_without_the_hooks() {
    let app = json!({"module_id":"test-chat-views","capabilities":{"provides":["app-server/v1"]}});
    let lane = lane(Lane::Review, std::slice::from_ref(&app));
    lane.runner
        .refuse_plan_readers
        .store(true, Ordering::SeqCst);
    allow(&lane.manager, GUARD);
    list(&lane.manager, &[(GUARD, "running")], &[app]);
    let mut session = lane
        .open()
        .await
        .unwrap_or_else(|error| panic!("{}", message(&error)));
    assert!(session.send("Review this".into()).await.is_err());
    let sends = lane.sends();
    assert!(!sends.is_empty());
    for send in sends {
        assert_guarded(&send["plan"]);
    }
}
