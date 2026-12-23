use crate::runtime_tests::lifecycle::task_lifecycle_refused_send::connect_refusal_daemon;
use prefrontal_core::manager::store::ManagerTaskStore;

use crate::runtime_tests::consult_worktree::worktree_runtime::record_guide_launch;

use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;

use crate::clock::now_ms;
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::lifecycle::task_lifecycle::{
    assert_only_planned_sends, assert_scripts_spent, mason_plan_spec, mason_send_ok,
    read_only_worker_plan_spec, record_starting_steer_task, seed_running_broca_task,
    BrocaWorkerTest,
};
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

fn set_size_test_prompt(rt: &ManagerRuntime, task_id: &str, text: &str) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
        "UPDATE manager_task SET initial_prompt_json=?1, substrate='broca', owner_provider_id=?2, model_json=?3, task_state='starting', started_at=?4 WHERE background_task_id=?5",
        rusqlite::params![json!({"parts":[{"type":"text","text":text}]}).to_string(), BROCA_SUBSTRATE_OWNER,
            r#"{"providerID":"openai","modelID":"gpt-5"}"#, now_ms(), task_id],
    ).unwrap();
    *rt.work.broca_worker_test.lock().unwrap() = Some(BrocaWorkerTest {
        allow_paths: vec![],
        compositions: vec![Ok(read_only_worker_plan_spec("sidekick.gather")); 3].into(),
        sends: Default::default(),
    });
}

struct SizeTestScopePort;

#[async_trait::async_trait]
impl crate::scope_owner::ScopeSyncPort for SizeTestScopePort {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<subc_protocol::scope::ScopeRecord>,
    ) -> Result<crate::scope_owner::AcceptedSync, subc_client_rs::ScopeCallError> {
        Ok(crate::scope_owner::AcceptedSync {
            generation,
            results: scopes
                .into_iter()
                .map(|scope| subc_protocol::scope::ScopeRecordResult {
                    scope_ref: scope.scope_ref,
                    scope_epoch: scope.scope_epoch,
                    outcome: subc_protocol::scope::ScopeRecordOutcome::Created,
                    code: None,
                    message: None,
                    version: Some(1),
                    parent_state: None,
                })
                .collect(),
            ended: vec![],
        })
    }
}

struct SizeTestScopeOwner(
    Arc<dyn crate::scope_owner::RunScopeOwner>,
    tokio::task::JoinHandle<()>,
);
impl Drop for SizeTestScopeOwner {
    fn drop(&mut self) {
        self.1.abort();
        crate::scope_owner::clear_current_scope_owner(&self.0);
    }
}

async fn sync_size_test_scopes(rt: &ManagerRuntime) -> SizeTestScopeOwner {
    // The transport fixture tests payload sizes, but managed sends still need
    // an accepted worker scope before they can reach that transport.
    let owner = Arc::new(crate::scope_owner::ScopeOwner::new(
        rt.store.clone(),
        SizeTestScopePort,
        prefrontal_core::MODULE_ID,
    ));
    let registered: Arc<dyn crate::scope_owner::RunScopeOwner> = owner.clone();
    crate::scope_owner::set_current_scope_owner(registered.clone());
    assert!(
        matches!(owner.sync_once(now_ms()).await, crate::scope_owner::SyncOutcome::Sent { refused, .. } if refused.is_empty())
    );
    let task = crate::scope_owner::spawn_sync_loop(owner, std::future::pending());
    SizeTestScopeOwner(registered, task)
}

#[test]
fn initial_prompt_real_client_carries_more_than_64_kib() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("large-first-message");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        let id = "bg_large_first_message";
        seed_running_broca_task(&rt, id, "ses_large_first_message");
        let text = "x".repeat(67_769);
        set_size_test_prompt(&rt, id, &text);
        let _scopes = sync_size_test_scopes(&rt).await;
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert!(
            rt.work
                .recover_one_settled_create(rt.work_context().ports, &task)
                .await
        );
        assert_eq!(
            rt.store
                .get_task(id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
        let sends = daemon.sends();
        assert_eq!(sends.len(), 1);
        assert!(sends[0].to_string().len() > 64 * 1024);
        assert!(sends[0].to_string().contains(&text));
    });
}

#[test]
fn initial_prompt_over_transport_ceiling_fails_immediately() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("over-frame-limit");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        let id = "bg_over_frame_limit";
        seed_running_broca_task(&rt, id, "ses_over_frame_limit");
        set_size_test_prompt(
            &rt,
            id,
            &"x".repeat(subc_protocol::MAX_FRAME_BODY_LEN as usize + 1),
        );
        let _scopes = sync_size_test_scopes(&rt).await;
        let reply = rt
            .work
            .llm_runner_consumer_runtime_start_task_body(rt.work_context().ports, id)
            .await
            .unwrap();
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["code"], "session_send_too_large", "{reply}");
        let failed = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(
            failed.task_state.as_deref(),
            Some("error"),
            "a permanent refusal must not wait for the retry deadline"
        );
        assert_eq!(
            failed.terminal_reason.as_deref(),
            Some("session_send_too_large")
        );
        let error = failed.last_error.as_deref().unwrap();
        assert!(
            error.contains("bytes") && error.contains("67108864"),
            "{error}"
        );
        assert!(
            daemon.sends().is_empty(),
            "oversized requests must be refused before transport dispatch"
        );
        let intent = rt
            .store
            .get_intent(&format!("initial-prompt-{id}"))
            .unwrap()
            .unwrap();
        assert_eq!(intent.error_code.as_deref(), Some("session_send_too_large"));
    });
}

#[test]
fn initial_prompt_oversized_is_measured_not_journaled() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("oversized-journal");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        let id = "bg_over_frame_limit";
        seed_running_broca_task(&rt, id, "ses_over_frame_limit");
        set_size_test_prompt(
            &rt,
            id,
            &"x".repeat(subc_protocol::MAX_FRAME_BODY_LEN as usize + 1),
        );
        let _scopes = sync_size_test_scopes(&rt).await;
        let reply = rt.work.llm_runner_consumer_runtime_start_task_body(rt.work_context().ports, id).await.unwrap();
        assert_eq!(reply["code"], "session_send_too_large", "{reply}");
        let intent = rt.store.get_intent(&format!("initial-prompt-{id}")).unwrap().unwrap();
        assert!(intent.payload_json.len() < 64 * 1024,
            "an unsendable prompt must not be copied into the intent; refusal: {:?}", intent.error_json);
        let payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
        let measured = &payload[crate::llm_runner_consumer::send_size::REPLACED_PROMPT];
        assert_eq!(measured["payload_replaced"], true);
        assert_eq!(measured["prompt_json_bytes"], 67_108_867);
        // Keep the exact frame size, including the plan, model pin,
        // conversation key and message marks, not just the prompt's length.
        let refusal: Value = serde_json::from_str(intent.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(refusal["detail"]["body_bytes"], 67_110_463);
        assert_eq!(refusal["message"], "session_send_too_large: session.send body is 67110463 bytes; maximum is 67108864 bytes; shorten the message or move material into named input files");
        let task = rt.store.get_task(id).unwrap().unwrap();
        let state: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
        assert!(state["last_send"].is_null());
        assert!(state["send_requests"].as_object().is_none_or(|sends| sends.is_empty()));
        assert!(state["run_sends"].as_object().is_none_or(|sends| sends.is_empty()));
        assert!(daemon.sends().is_empty());
    });
}

/// The refusal's code decides the launch, never `detail.class`: an `open_failed`
/// ends it whether or not a class is present, and a `transient` keeps it alive (its
/// send waits in the refused-send queue) even when its class says permanent.
#[test]
fn initial_prompt_permanent_admission_fails_but_transient_retries() {
    for (label, refusal, fails) in [
        (
            "permanent",
            json!({"code":"open_failed","message":"invalid model","detail":{"class":"permanent"}}),
            true,
        ),
        (
            "bare-open-failed",
            json!({"code":"open_failed","message":"module is restarting"}),
            true,
        ),
        (
            "transient",
            json!({"code":"transient","message":"module is restarting","detail":{"class":"permanent"}}),
            false,
        ),
    ] {
        let rt = runtime();
        let daemon = FakeSubcDaemon::for_refused_send_tests(label);
        daemon.set_send_error(Some(refusal));
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            connect_refusal_daemon(&rt, &daemon).await;
            let id = "bg_admission_class";
            seed_running_broca_task(&rt, id, "ses_admission_class");
            set_size_test_prompt(&rt, id, "first message");
            let _scopes = sync_size_test_scopes(&rt).await;
            let task = rt.store.get_task(id).unwrap().unwrap();
            // A final refusal fails the launch; a retryable one leaves it to proceed.
            let progressed = rt
                .work
                .recover_one_settled_create(rt.work_context().ports, &task)
                .await;
            if fails {
                assert!(!progressed, "{label}");
            }
            let after = rt.store.get_task(id).unwrap().unwrap();
            if fails {
                assert_eq!(after.task_state.as_deref(), Some("error"), "{label}");
                assert_eq!(after.terminal_reason.as_deref(), Some("open_failed"));
                assert!(after.last_error.unwrap().contains("bytes"));
            } else {
                assert_ne!(after.task_state.as_deref(), Some("error"), "{label}");
                assert!(after.terminal_reason.is_none(), "{label}");
            }
            assert_eq!(daemon.sends().len(), 1);
        });
    }
}

#[test]
fn initial_prompt_over_cap_directory_is_bounded_and_worker_starts() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("directory-first-message");
    let id = "bg_directory_first_message";
    record_guide_launch(&rt, id, None);
    rt.core_ctx.worktrees.lock().unwrap().prepare = Some(Vec::new());
    let relative = ".cortexkit/internal-docs/investigations/large-directory";
    let source = rt.core_ctx.project_root.join(relative);
    std::fs::create_dir_all(&source).unwrap();
    for index in 0..1500 {
        std::fs::File::create(source.join(format!("{index:04}-{}.md", "context".repeat(8))))
            .unwrap()
            .set_len(16 * 1024)
            .unwrap();
    }
    set_size_test_prompt(
        &rt,
        id,
        &format!("Read {relative}/\n{}", "brief ".repeat(750)),
    );
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        rt.materialize_pending_worktree(id).await.unwrap();
        let task = rt.store.get_task(id).unwrap().unwrap();
        let first = task.initial_prompt_json.as_deref().unwrap();
        assert!(
            first.len() < 16 * 1024,
            "first prompt inflated to {} bytes",
            first.len()
        );
        // A named folder over 512 files or 8 MiB is copied not at all and named
        // as one entry, so 1500 files cannot inflate the first prompt.
        assert!(
            first.contains(&format!(
                "{relative}/ (24576000 bytes): folder over 512 files or 8 MiB; name the files"
            )),
            "the notice must name the refused folder once: {first}"
        );
        let wt = parse_worktree(&task).unwrap();
        assert!(!Path::new(&wt.path).join(relative).exists());
        rt.store
            .set_task_session(
                id,
                "ses_directory_first_message",
                task.row_version,
                now_ms(),
            )
            .unwrap();
        let _scopes = sync_size_test_scopes(&rt).await;
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert!(
            rt.work
                .recover_one_settled_create(rt.work_context().ports, &task)
                .await
        );
        assert_eq!(
            rt.store
                .get_task(id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
        assert_eq!(daemon.sends().len(), 1);
        assert!(daemon.sends()[0].to_string().len() < 20 * 1024);
    });
}

#[test]
fn hydration_refusal_log_claim_is_once_per_task_and_durable() {
    let rt = runtime();
    for id in ["bg_refusal_log_a", "bg_refusal_log_b"] {
        record_starting_steer_task(&rt, id, None);
        assert!(rt.claim_hydration_refusal_log(id));
        assert!(!rt.claim_hydration_refusal_log(id));
        let task = rt.store.get_task(id).unwrap().unwrap();
        let progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
        assert_eq!(progress["internalDocInputRefusalLogged"], true);
    }
}

#[test]
fn mason_large_initial_prompt_does_not_rehydrate_its_own_skip_notice() {
    let rt = runtime();
    let id = "bg_mason_skip_notice";
    record_guide_launch(&rt, id, None);
    rt.core_ctx.worktrees.lock().unwrap().prepare = Some(Vec::new());
    // Reserve 120 MiB as if attachments were copied at preflight. The three
    // folders fit the per-folder cap, but not the space left for named files.
    let relative = ".cortexkit/internal-docs/investigations/over-total-cap";
    let second = ".cortexkit/internal-docs/investigations/over-total-cap-2";
    let third = ".cortexkit/internal-docs/investigations/over-total-cap-3";
    for folder in [relative, second, third] {
        let source = rt.core_ctx.project_root.join(folder);
        std::fs::create_dir_all(&source).unwrap();
        for index in 0..9 {
            std::fs::File::create(source.join(format!("{index:04}.md")))
                .unwrap()
                .set_len(900 * 1024)
                .unwrap();
        }
    }
    set_size_test_prompt(
        &rt,
        id,
        &format!(
            "Read {relative}/ and {second}/ and {third}/\n{}",
            "b".repeat(65_000)
        ),
    );
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
        "UPDATE manager_task SET agent='mason', initial_prompt_json=json_set(initial_prompt_json,'$.workload','mason','$._core_hydration_attached_bytes',?2) WHERE background_task_id=?1", rusqlite::params![id, 120 * 1024 * 1024],
    ).unwrap();
    *rt.work.broca_worker_test.lock().unwrap() = Some(BrocaWorkerTest {
        allow_paths: vec![],
        compositions: vec![Ok(mason_plan_spec())].into(),
        sends: vec![mason_send_ok()].into(),
    });
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        rt.materialize_pending_worktree(id).await.unwrap();
        let task = rt.store.get_task(id).unwrap().unwrap();
        let first = task.initial_prompt_json.as_deref().unwrap();
        assert!(
            first.len() > 64 * 1024 && first.len() < 70 * 1024,
            "{} bytes",
            first.len()
        );
        let omitted = format!("{third}/0000.md");
        assert!(first.contains(&omitted));
        assert_eq!(
            first
                .matches("These files your brief names weren't copied into your checkout. Ask your parent if you need one:")
                .count(),
            1
        );
        let worktree = parse_worktree(&task).unwrap();
        let omitted = Path::new(&worktree.path).join(omitted);
        assert!(!omitted.exists());
        let reply = rt.work.llm_runner_consumer_runtime_start_task_body(rt.work_context().ports, id).await.unwrap();
        assert_eq!(reply["state"], "running", "the notice must not turn omitted directory entries into required individual files: {reply}");
        assert!(!omitted.exists());
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(
            task.task_state.as_deref(),
            Some("running"),
            "{:?}",
            task.last_error
        );
        assert_only_planned_sends(&rt, &task, &[""]);
        assert_scripts_spent(&rt);
        assert_eq!(
            task.initial_prompt_json
                .as_deref()
                .unwrap()
                .matches("These files your brief names weren't copied into your checkout. Ask your parent if you need one:")
                .count(),
            1
        );
    });
}

#[test]
fn initial_prompt_failure_logs_once_per_code_and_keeps_class_and_size() {
    use crate::llm_runner_consumer::call_failure_log::initial_prompt_failure;
    let rt = runtime();
    let id = "bg_send_failure_logs";
    record_starting_steer_task(&rt, id, None);
    assert!(initial_prompt_failure(
        &rt.store,
        id,
        "not_sent",
        false,
        67_769,
        "socket unavailable"
    ));
    assert!(!initial_prompt_failure(
        &rt.store,
        id,
        "not_sent",
        false,
        67_769,
        "socket unavailable again"
    ));
    assert!(initial_prompt_failure(
        &rt.store,
        id,
        "config",
        true,
        67_236,
        "invalid model"
    ));
    let task = rt.store.get_task(id).unwrap().unwrap();
    let progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    let failures = &progress["initialPromptSendFailures"];
    assert_eq!(failures.as_object().unwrap().len(), 2);
    assert_eq!(failures["not_sent"]["class"], "transient");
    assert_eq!(failures["not_sent"]["payloadBytes"], 67_769);
    assert_eq!(failures["config"]["class"], "permanent");
    assert_eq!(failures["config"]["payloadBytes"], 67_236);
}

/// Runs a worker's real first send on a thread whose whole stack is `stack`
/// bytes: the launch's start body, plan attachment, effect dispatch, the
/// runner consumer's send and the wait for its receipt, through the subc
/// client to a fake daemon. Only plan composition is scripted. Exceeding the
/// stack aborts the test process with "has overflowed its stack".
fn first_send_within(stack: usize) {
    std::thread::Builder::new()
        .name("first-send-stack".into())
        .stack_size(stack)
        .spawn(|| {
            let rt = runtime();
            let daemon = FakeSubcDaemon::for_refused_send_tests("first-send-stack");
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    connect_refusal_daemon(&rt, &daemon).await;
                    let id = "bg_first_send_stack";
                    seed_running_broca_task(&rt, id, "ses_first_send_stack");
                    set_size_test_prompt(&rt, id, "Read the brief and start.");
                    let _scopes = sync_size_test_scopes(&rt).await;
                    let reply = rt
                        .work
                        .llm_runner_consumer_runtime_start_task_body(rt.work_context().ports, id)
                        .await
                        .unwrap();
                    assert_eq!(reply["state"], "running", "{reply}");
                    assert_eq!(daemon.sends().len(), 1);
                });
        })
        .unwrap()
        .join()
        .expect("the first send completes within its stack");
}

/// A worker's first send runs on a tokio worker thread (2 MiB of stack by
/// default) beneath the launch's start. Unoptimized builds, which the
/// real-daemon tests run, give every await site in an async function its own
/// stack slot sized like the awaited future, and the send nests many such
/// frames. An overflow of the worker stack aborts core, so the large futures on
/// this path live on the heap, and the test holds the rest to 768 KiB.
#[test]
fn first_send_runs_within_a_bounded_stack() {
    first_send_within(768 * 1024);
}

/// Runs a worker's first send and then an owner's prompt to the running worker on
/// a thread whose whole stack is `stack` bytes, as [`first_send_within`] does for
/// the first send. The prompt goes through `manager.prompt`, the steer dispatch
/// task it spawns, effect dispatch and the runner consumer's send.
fn steer_within(stack: usize) {
    std::thread::Builder::new()
        .name("steer-stack".into())
        .stack_size(stack)
        .spawn(|| {
            let rt = runtime();
            let daemon = FakeSubcDaemon::for_refused_send_tests("steer-stack");
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    connect_refusal_daemon(&rt, &daemon).await;
                    let id = "bg_steer_stack";
                    seed_running_broca_task(&rt, id, "ses_steer_stack");
                    set_size_test_prompt(&rt, id, "Read the brief and start.");
                    let _scopes = sync_size_test_scopes(&rt).await;
                    let reply = rt
                        .work
                        .llm_runner_consumer_runtime_start_task_body(rt.work_context().ports, id)
                        .await
                        .unwrap();
                    assert_eq!(reply["state"], "running", "{reply}");
                    let steered = rt
                        .dispatch_with_scope(
                            None,
                            "manager.prompt",
                            json!({"backgroundTaskId": id, "prompt": "Look at the failing test first.",
                                "idempotencyKey": "steer-stack"}),
                        )
                        .await
                        .unwrap();
                    assert_eq!(steered["ok"], true, "{steered}");
                    assert_eq!(daemon.sends().len(), 2, "{steered}");
                });
        })
        .unwrap()
        .join()
        .expect("the steer completes within its stack");
}

/// An owner's prompt to a running worker runs beneath a tool-call request on a
/// tokio worker thread (2 MiB of stack by default). Core's part of the prompt (the
/// `manager.prompt` request and the steer dispatch it spawns) must fit in 1 MiB in an
/// unoptimized build, which leaves the rest of the worker stack for the request
/// frames above it.
#[test]
fn steer_runs_within_a_bounded_stack() {
    steer_within(1024 * 1024);
}
