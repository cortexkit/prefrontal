use crate::broca_runaway_loop_samples::Case;
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::work_settlement_items::run_scoped_finalization_ids;
use crate::runtime_tests::lifecycle::task_lifecycle::{
    completion_notice, notice_text, poll_broca, register_parent_heads, seed_noticed_broca_task,
    set_pending_error, worker_prompts,
};
use crate::task_lifecycle::broca_provider_retry::{
    broca_admission_retry_wait, broca_provider_retry, broca_provider_retry_wait,
};
use prefrontal_core::manager::store::ManagerTaskStore;
use serde_json::Value;

#[tokio::test]
async fn runaway_loop_mason_permanent_errors_fail_without_retry() {
    for sample in crate::broca_runaway_loop_samples::status_samples()
        .filter(|sample| sample.case != Case::RecoveredCut)
    {
        for via_run_finished in [false, true] {
            let rt = runtime();
            register_parent_heads(&rt);
            let (task_id, session_id) = ("bg_runaway_loop", "ses_runaway_loop");
            seed_noticed_broca_task(&rt, task_id, session_id);
            let task = rt.store.get_task(task_id).unwrap().unwrap();
            let mut run: crate::llm_runner_consumer::LlmRunnerRunState =
                serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
            let previous = run.latest_run_id.replace(sample.run_id.to_owned()).unwrap();
            let send = run.run_sends.remove(&previous).unwrap();
            run.run_sends.insert(sample.run_id.into(), send);
            rt.store
                .set_task_substrate_run_json(
                    task_id,
                    Some(&serde_json::to_string(&run).unwrap()),
                    crate::clock::now_ms(),
                )
                .unwrap();
            rt.bootstrap_running_candidacy(session_id);
            crate::runtime_tests::lifecycle::task_lifecycle::script_broca_status(
                &rt,
                sample.status_answer(),
            );
            if via_run_finished {
                set_pending_error(&rt, session_id, "Broca run finished with reason error");
                rt.work.drain_pending_errors(rt.work_context().ports).await;
            } else {
                poll_broca(&rt, session_id).await;
            }

            let task = rt.store.get_task(task_id).unwrap().unwrap();
            assert_eq!(task.task_state.as_deref(), Some("error"), "{}", sample.name);
            assert_eq!(
                task.terminal_reason.as_deref(),
                Some("session_error"),
                "{}",
                sample.name
            );
            assert_eq!(broca_provider_retry(&task).attempts, 0, "{}", sample.name);
            assert!(
                broca_provider_retry_wait(&task).is_none(),
                "{}",
                sample.name
            );
            assert!(
                broca_admission_retry_wait(&task).is_none(),
                "{}",
                sample.name
            );
            assert_eq!(
                task.session_id.as_deref(),
                Some(session_id),
                "{}",
                sample.name
            );
            assert!(
                worker_prompts(&rt, "").is_empty(),
                "{}: no transient retry, continuation or context revival",
                sample.name
            );
            let code = sample.provider_code().unwrap();
            let message = sample.error().unwrap()["message"]
                .as_str()
                .unwrap()
                .to_owned();
            let last_error = task.last_error.as_deref().unwrap();
            assert!(
                last_error.contains("class permanent"),
                "{}: {last_error}",
                sample.name
            );
            assert!(
                last_error.contains(&format!("provider code {code}")),
                "{}: {last_error}",
                sample.name
            );
            assert!(
                !last_error.contains(&message),
                "{}: {last_error}",
                sample.name
            );

            let (_, notify_id) = run_scoped_finalization_ids(&task);
            let failure = completion_notice(&rt, &notify_id)
                .unwrap()
                .expect("parent failure notice");
            let payload: Value = serde_json::from_str(&failure.payload_json).unwrap();
            let text = notice_text(&payload);
            assert!(text.contains(code), "{}: {text}", sample.name);
            assert!(!text.contains(&message), "{}: {text}", sample.name);
        }
    }
}

#[tokio::test]
async fn broca_recovered_cut_mason_status_records_no_run_failure() {
    let sample = crate::broca_runaway_loop_samples::SAMPLES
        .iter()
        .find(|sample| sample.case == Case::RecoveredCut)
        .unwrap();
    let rt = runtime();
    register_parent_heads(&rt);
    let (task_id, session_id) = ("bg_recovered_cut", "ses_recovered_cut");
    seed_noticed_broca_task(&rt, task_id, session_id);
    rt.bootstrap_running_candidacy(session_id);
    crate::runtime_tests::lifecycle::task_lifecycle::script_broca_status(
        &rt,
        sample.status_answer(),
    );
    poll_broca(&rt, session_id).await;

    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_ne!(task.terminal_reason.as_deref(), Some("session_error"));
    assert!(task.last_error.is_none(), "{task:?}");
    assert_eq!(broca_provider_retry(&task).attempts, 0);
    assert!(broca_provider_retry_wait(&task).is_none());
    assert!(broca_admission_retry_wait(&task).is_none());
}
