use std::cell::RefCell;

use prefrontal_base::llm_runner_consumer::LlmRunnerLineageRunState;
use prefrontal_campaign::consult::runtime::{
    capture_consult_scripted_sends_for_test, take_consult_scripted_sends_for_test,
};
use prefrontal_core::consult::transitions::LifecyclePhase;
use prefrontal_core::consult::{
    LlmAttemptRecord, LlmAttemptState, CONSERVATIVE_REQUESTED_PLAN_JSON,
};

use super::*;
use crate::runtime_tests::spec_campaign::campaign_scaffolding::install_cancel_probe_script;

thread_local! {
    // Both runtimes in a restart test discover the providers available on the test's thread.
    static PROVIDERS: RefCell<Option<Vec<ProviderCatalog>>> = const { RefCell::new(None) };
}

pub(in super::super) fn fixture_providers() -> Option<Vec<ProviderCatalog>> {
    PROVIDERS.with(|providers| providers.borrow().clone())
}

pub(super) struct Providers;

impl Providers {
    pub(super) fn set(providers: Vec<ProviderCatalog>) -> Self {
        PROVIDERS.with(|current| *current.borrow_mut() = Some(providers));
        Self
    }
}

impl Drop for Providers {
    fn drop(&mut self) {
        PROVIDERS.with(|providers| *providers.borrow_mut() = None);
    }
}

fn start_follower(
    consumer: &Arc<CatalogConsumer>,
    wake: &Arc<Refresh>,
) -> tokio::task::JoinHandle<()> {
    let consumer = consumer.clone();
    let wake = wake.clone();
    tokio::spawn(async move { consumer.follow_install_roles(&wake).await })
}

fn snapshot(rt: &ManagerRuntime, id: &str) -> ConsultSnapshot {
    rt.store.get_consult_snapshot(id).unwrap().unwrap()
}

fn start_consult(rt: &ManagerRuntime, id: &str, member: &PanelMember) -> ConsultSnapshot {
    let consult = create_runtime_consult(rt, id, &[]);
    rt.store
        .record_executable_plan(id, consult.phase_epoch, CONSERVATIVE_REQUESTED_PLAN_JSON, 1)
        .unwrap();
    rt.store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                consult_id: id.into(),
                round: 0,
                panel_json: json!([member]).to_string(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "panelist-recovery".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            super::super::super::now_ms(),
        )
        .unwrap();
    snapshot(rt, id)
}

fn restart(original: &ManagerRuntime) -> Arc<ManagerRuntime> {
    let mut restarted = ManagerRuntime::new_with_sqlite_path(
        original.store.clone(),
        original.core_ctx.connection_file.clone(),
        original.core_ctx.sqlite_path.clone(),
        original.core_ctx.project_root.clone(),
    )
    .fenced_for_tests();
    let epoch = super::super::super::now_ms();
    let start = tokio::time::Instant::now();
    restarted.set_consult_recovery_clock_for_tests(Arc::new(move || {
        epoch + start.elapsed().as_millis() as i64
    }));
    restarted.campaign.consult.use_manual_drives_for_test();
    install_cancel_probe_script(
        &restarted,
        Some(LlmRunnerLineageRunState::Active),
        None,
        epoch,
    );
    restarted
        .campaign
        .consult_probe_script
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .send_acknowledged = true;
    Arc::new(restarted)
}

async fn recover(rt: &Arc<ManagerRuntime>) -> Vec<Value> {
    capture_consult_scripted_sends_for_test();
    rt.campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;
    take_consult_scripted_sends_for_test()
        .iter()
        .map(|payload| serde_json::from_str(payload).unwrap())
        .collect()
}

fn choice(rt: &ManagerRuntime, consult: &ConsultRecord) -> WorkerRoleChoice {
    read_capture(Some(&pin(rt, consult)))
        .unwrap()
        .unwrap()
        .worker_role
        .unwrap()
}

fn row(rt: &ManagerRuntime, attempt: &LlmAttemptRecord) -> LlmAttemptRecord {
    rt.store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    OwnerAway,
    DelegateAdded,
    ReplacedBeforeNextMember,
    ReplacedWithNewText,
    ReplacedWithSameText,
    ReplacedWhileUnread,
    ProviderRemoved,
    ProviderChanged,
}

async fn panelist_recovery_case(change: Change) {
    let rt = runtime();
    rt.campaign.consult.use_manual_drives_for_test();
    let member = member();
    let id = "ct_panelist_recovery";
    let before = start_consult(&rt, id, &member);
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    let agent = crate::entorhinal_sessions::initiating_agent(&rt.store, "parent").unwrap();

    let mut wire = Wire::default();
    let mut a = wire.role("@cortexkit/role-panel-a", TEMPLATE);
    a.root = true;
    let b = wire.role(
        "@cortexkit/role-panel-b",
        if change == Change::ReplacedWithSameText {
            TEMPLATE
        } else {
            "Replacement marker"
        },
    );
    let persona = wire.package(
        "@cortexkit/persona-panel",
        "persona",
        "Head persona",
        json!({
            "prompt":"prompt.jinja","capabilities":[],"skills":[],"flows":[],
            "delegates_to":{(CONTRACT):b.name},
        }),
        json!({(b.name.clone()):"^1"}),
    );
    let root = ScratchDir::new("panelist-recovery");
    let wire = Arc::new(wire);
    let consumer = attach(&rt, &root, wire.clone());
    let wake = Arc::new(Refresh::default());
    let follower = start_follower(&consumer, &wake);
    publish(
        &consumer,
        &wire,
        &wake,
        "install-a",
        std::slice::from_ref(&a),
    )
    .await;
    let mut providers = Providers::set(vec![provider(json!({"type":"object"}))]);
    let original = if change == Change::ReplacedBeforeNextMember {
        // The consult has pinned A, but this member has not yet been prepared.
        rt.resolve_panelist_material(&before.consult, "mock", "member", None, true, "broca")
            .await
            .unwrap();
        None
    } else {
        Some(
            rt.campaign
                .prepare_member_attempt(
                    rt.owned_campaign_ports(),
                    &before,
                    0,
                    &member,
                    None,
                    1,
                    true,
                )
                .await
                .unwrap(),
        )
    };
    assert_eq!(
        choice(&rt, &before.consult).digest.as_deref(),
        Some(a.manifest_sha256.as_str())
    );
    follower.abort();
    assert!(follower.await.unwrap_err().is_cancelled());

    let restarted = restart(&rt);
    let consumer = attach(&restarted, &root, wire.clone());

    if change == Change::ReplacedWhileUnread {
        let start = tokio::time::Instant::now();
        assert!(recover(&restarted).await.is_empty());
        assert!(start.elapsed() >= Duration::from_secs(10));
        let original = original.as_ref().unwrap();
        let deferred = row(&restarted, original);
        assert_eq!(deferred.state, LlmAttemptState::Prepared);
        assert!(deferred.sent_at.is_none());
        assert_eq!(deferred.attempt_n, original.attempt_n);
        assert!(deferred.next_action_at > original.next_action_at);
        let context: Value =
            serde_json::from_str(deferred.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(context["preparedSendBlock"]["count"], 1);
        assert_eq!(
            context["preparedSendBlock"]["cause"]["code"],
            "catalog_roles_unavailable"
        );
        assert_eq!(
            snapshot(&restarted, id).consult.phase,
            LifecyclePhase::Fanout
        );
        assert_eq!(
            choice(&restarted, &before.consult).digest.as_deref(),
            Some(a.manifest_sha256.as_str())
        );
    }

    let follower = start_follower(&consumer, &wake);
    let keep_a = matches!(
        change,
        Change::OwnerAway
            | Change::DelegateAdded
            | Change::ProviderRemoved
            | Change::ProviderChanged
    );
    let installed = if keep_a { &a } else { &b };
    let pins = match change {
        Change::DelegateAdded => vec![a.clone(), persona.clone(), b.clone()],
        Change::ReplacedBeforeNextMember => vec![persona.clone(), b.clone()],
        _ => vec![installed.clone()],
    };
    publish(&consumer, &wire, &wake, "install-after-restart", &pins).await;
    if matches!(
        change,
        Change::DelegateAdded | Change::ReplacedBeforeNextMember
    ) {
        select_catalog_persona(&restarted, &agent, &persona);
    }
    if change == Change::ReplacedWhileUnread {
        assert!(
            recover(&restarted).await.is_empty(),
            "the retry is still deferred"
        );
        tokio::time::advance(Duration::from_secs(5)).await;
    }
    if change == Change::ProviderRemoved {
        let mut remaining = provider(json!({"type":"object"}));
        remaining
            .manifest
            .tools
            .retain(|tool| !tool.capabilities.iter().any(|tag| tag == EXTRA));
        drop(providers);
        providers = Providers::set(vec![remaining]);
    } else if change == Change::ProviderChanged {
        drop(providers);
        providers = Providers::set(vec![provider(
            json!({"type":"object","properties":{"query":{"type":"string"}}}),
        )]);
    }

    let mut sends = recover(&restarted).await;
    if change == Change::OwnerAway {
        assert_eq!(
            sends.len(),
            1,
            "recovery must send without an owner session"
        );
    }
    let changed = matches!(
        change,
        Change::ReplacedWithNewText | Change::ReplacedWhileUnread | Change::ProviderChanged
    );
    if changed || change == Change::ProviderRemoved {
        let old = row(&restarted, original.as_ref().unwrap());
        assert_eq!(old.state, LlmAttemptState::Superseded);
        assert!(old.sent_at.is_none());
        assert!(old.cancel_requested_at.is_some());
        assert!(sends.is_empty(), "nothing may dispatch the stale payload");
    }
    let pinned = choice(&restarted, &before.consult);
    assert_eq!(
        pinned.digest.as_deref(),
        Some(installed.manifest_sha256.as_str())
    );
    if change == Change::ReplacedBeforeNextMember {
        assert_eq!(pinned.source, WorkerRoleSource::Persona);
    } else {
        assert_eq!(pinned.source, WorkerRoleSource::Computer);
    }

    if change == Change::ProviderRemoved {
        assert!(recover(&restarted).await.is_empty());
        let after = snapshot(&restarted, id);
        assert_eq!(
            after.attempts.len(),
            1,
            "a refusal must not create another attempt"
        );
        assert_eq!(after.consult.phase, LifecyclePhase::Failed);
        let error: Value =
            serde_json::from_str(after.attempts[0].error_json.as_deref().unwrap()).unwrap();
        assert_eq!(error["code"], "capability_unavailable");
        assert_eq!(error["tag"], EXTRA);
        assert_eq!(error["role"], pinned.id);
        let rounds = restarted.store.list_panel_rounds(id).unwrap();
        let shortfall: Value =
            serde_json::from_str(rounds[0].shortfall_json.as_deref().unwrap()).unwrap();
        assert!(shortfall["causes"].as_array().unwrap().iter().any(|cause| {
            cause["detail"] == "capability_unavailable"
                && cause["tag"] == EXTRA
                && cause["role"] == pinned.id
        }));
    } else {
        if sends.is_empty() {
            // The next due pass sends the new row without consuming a retry.
            tokio::time::advance(Duration::from_millis(50)).await;
            sends = recover(&restarted).await;
        }
        assert_eq!(sends.len(), 1);
        assert!(
            recover(&restarted).await.is_empty(),
            "a member cannot send twice"
        );
        let after = snapshot(&restarted, id);
        assert_eq!(after.attempts.len(), if changed { 2 } else { 1 });
        let sent = after
            .attempts
            .iter()
            .find(|attempt| attempt.sent_at.is_some())
            .unwrap();
        assert_eq!(sent.attempt_n, 1);
        assert_eq!(sent.send_id, sends[0]["send_id"]);
        if let Some(original) = original {
            if changed {
                assert_ne!(sent.attempt_id, original.attempt_id);
                assert_ne!(sent.session_id, original.session_id);
            } else {
                assert_eq!(sent.attempt_id, original.attempt_id);
                assert_eq!(sent.payload_digest, original.payload_digest);
            }
        }
        let system = sends[0]["system"].as_str().unwrap();
        assert!(
            system.starts_with(if keep_a || change == Change::ReplacedWithSameText {
                "Panel marker with probe"
            } else {
                "Replacement marker"
            })
        );
        let tool = sends[0]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "panel_probe")
            .unwrap();
        assert_eq!(
            tool["input_schema"]["properties"]["query"]["type"],
            if change == Change::ProviderChanged {
                json!("string")
            } else {
                Value::Null
            }
        );
    }
    drop(providers);
    follower.abort();
    assert!(follower.await.unwrap_err().is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn panelist_recovery_after_restart_without_owner_session_sends_the_member() {
    panelist_recovery_case(Change::OwnerAway).await;
}

#[tokio::test]
async fn worker_start_with_unreadable_role_describe_waits_for_runner() {
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca;
    use prefrontal_core::manager::substrate::WorkerPlacement;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core::manager::task_state::TaskTransitionEvent;
    use prefrontal_core::manager::ManagerTaskStore;

    let rt = runtime();
    let id = "bg_describe_unreadable";
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                agent: Some("mason".into()),
                task_state: Some("starting".into()),
                status_snapshot: "starting".into(),
                substrate: Some("broca".into()),
                model_json: Some(
                    json!({"providerID":"mock","modelID":"member",
                        "runner":{"module":"broca","harness":"broca"}})
                    .to_string(),
                ),
                ..Default::default()
            },
            super::super::super::now_ms(),
        )
        .unwrap();
    let runner = EventBroca::new(Duration::ZERO, Duration::ZERO, "done");
    *runner.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1"}],"capabilities":["plans","structured_output"]
    });
    *runner.unreadable_describe_until.lock().unwrap() =
        Some(tokio::time::Instant::now() + Duration::from_secs(3600));
    rt.work
        .set_worker_runner_for_test(runner.placed_consumer(WorkerPlacement::new("broca", None)));

    let reply = rt
        .work
        .llm_runner_consumer_runtime_start_task_body(rt.work_context().ports, id)
        .await
        .unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(reply["state"], "waiting", "{reply}");
    assert_eq!(reply["reason"], "runner_unavailable", "{reply}");
    assert_eq!(task.task_state.as_deref(), Some("starting"));
    assert!(
        task.session_id.is_none(),
        "do not bind before checking runner fit"
    );
    assert!(task.terminal_reason.is_none());

    assert!(
        rt.work
            .recover_one_settled_create(rt.work_context().ports, &task)
            .await
    );
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("pending"));
    let mut progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    assert!(progress["runner_admission_unavailable_since"].is_i64());

    let now = super::super::super::now_ms();
    progress["runner_admission_unavailable_since"] = json!(now - 15 * 60_000);
    assert!(rt
        .work
        .transitioned_ok(
            rt.work_context().ports,
            id,
            TaskTransitionEvent::SchedulerAcquiredSlot,
            |update| update.progress_json = Some(progress.to_string()),
        )
        .await
        .unwrap());
    let reply = rt
        .work
        .llm_runner_consumer_runtime_start_task_body(rt.work_context().ports, id)
        .await
        .unwrap();
    assert_eq!(reply["state"], "error", "{reply}");
    assert_eq!(reply["code"], "runner_unavailable", "{reply}");
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.terminal_reason.as_deref(), Some("runner_unavailable"));
}

#[tokio::test(start_paused = true)]
async fn panelist_recovery_keeps_eligible_computer_pin_with_new_delegate() {
    panelist_recovery_case(Change::DelegateAdded).await;
}

#[tokio::test(start_paused = true)]
async fn panelist_recovery_reselects_before_preparing_next_member() {
    panelist_recovery_case(Change::ReplacedBeforeNextMember).await;
}

#[tokio::test(start_paused = true)]
async fn panelist_recovery_replaces_changed_prepared_payload() {
    panelist_recovery_case(Change::ReplacedWithNewText).await;
}

#[tokio::test(start_paused = true)]
async fn panelist_recovery_sends_identical_prepared_payload_as_is() {
    panelist_recovery_case(Change::ReplacedWithSameText).await;
}

#[tokio::test(start_paused = true)]
async fn panelist_recovery_defers_until_install_read_then_replaces_prepared_payload() {
    panelist_recovery_case(Change::ReplacedWhileUnread).await;
}

#[tokio::test(start_paused = true)]
async fn panelist_recovery_retires_prepared_attempt_when_provider_disappears() {
    panelist_recovery_case(Change::ProviderRemoved).await;
}

#[tokio::test(start_paused = true)]
async fn panelist_recovery_replaces_prepared_attempt_when_grant_schema_changes() {
    panelist_recovery_case(Change::ProviderChanged).await;
}
