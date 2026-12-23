use crate::broca_runaway_loop_samples::Case;
use crate::manager_runtime::tests::broca_terminal_backstop_fixture;
use prefrontal_core::manager::session_status::{CanonicalStatus, TerminalKind};
use prefrontal_core::manager::store::ManagerTaskStore;
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn runaway_loop_worker_liveness_and_harvest_status_readers_settle() {
    for sample in crate::broca_runaway_loop_samples::status_samples() {
        let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
        let consumer = crate::llm_runner_consumer::broca_service_tier_tests::consumer(sample.bytes);
        rt.work.set_llm_runner_consumer_for_test(Arc::new(consumer));
        rt.store
            .set_task_substrate_run_json(
                &task_id,
                Some(
                    &json!({
                        "active_run_id":sample.run_id,
                        "latest_run_id":sample.run_id,
                        "last_control_event_at":now - 300_000
                    })
                    .to_string(),
                ),
                now,
            )
            .unwrap();
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        let (canonical, snapshot) = rt
            .work
            .llm_runner_status_snapshot_with_poll(
                rt.work_context().ports,
                &task,
                &session,
                Some(now),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            snapshot.run_id.as_deref(),
            Some(sample.run_id),
            "{}",
            sample.name
        );
        assert_eq!(snapshot.error, sample.error(), "{}", sample.name);
        assert_eq!(
            canonical,
            if sample.case == Case::RecoveredCut {
                CanonicalStatus::Idle
            } else {
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed,
                }
            },
            "{}",
            sample.name
        );
        assert!(
            !rt.work
                .worker_runner_wait(rt.work_context().ports, &task, &session, now)
                .await,
            "{}",
            sample.name
        );
        assert_eq!(
            rt.work
                .mason_run_report_snapshot(&task, sample.run_id)
                .await
                .unwrap()
                .error,
            snapshot.error,
            "{}",
            sample.name
        );
        assert_eq!(
            rt.work
                .task_lifecycle_work_show_broca_status_snapshot(&task, &session, sample.run_id)
                .await
                .unwrap()
                .error,
            snapshot.error,
            "{}",
            sample.name
        );
        let (_, probed) = rt
            .work
            .llm_runner_probe_missed_terminal(rt.work_context().ports, &task, &session, now, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(probed.error, snapshot.error, "{}", sample.name);

        let consumer = crate::llm_runner_consumer::broca_service_tier_tests::consumer(sample.bytes);
        let harvested = rt
            .campaign
            .consult_attempt_run_status(
                rt.campaign_ports(),
                &rt.core_ctx.project_root,
                Some(&consumer),
                None,
                &session,
                Some(sample.run_id),
            )
            .await
            .unwrap();
        assert_eq!(harvested.error, snapshot.error, "{}", sample.name);
        assert_eq!(harvested.state, snapshot.state, "{}", sample.name);
    }
}
