mod session_liveness_order_tests {
    use crate::manager_runtime::tests::{runtime_with_projects_consumer, FakeProjectsConsumer};
    use crate::manager_runtime::work_prompt_items::SessionLivenessMetadata;
    use crate::projects_consumer::{SessionLivenessEmitter, SessionLivenessState};
    use std::sync::Arc;

    #[tokio::test]
    async fn runtime_liveness_reports_precede_following_snapshot() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        let runtime = runtime_with_projects_consumer(Arc::clone(&consumer));
        let emitter = Arc::new(SessionLivenessEmitter::new());
        *runtime.session_liveness_emitter.lock().unwrap() = Arc::clone(&emitter);
        for (state, at) in [
            (SessionLivenessState::Active, 100),
            (SessionLivenessState::Idle, 200),
        ] {
            runtime.work.emit_session_liveness_transition(
                runtime.work_context().ports,
                "s1",
                state,
                at,
                SessionLivenessMetadata::Known {
                    canonical_root: "/repo",
                    harness: "pi",
                    project_id_hint: Some("project".into()),
                },
            );
        }
        // The snapshot queues behind both reports even before the executor has
        // had a chance to run the emitter's worker.
        let sessions = emitter.snapshot_sessions().await;
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].state, SessionLivenessState::Idle);
        assert_eq!(sessions[0].last_activity_ms, 200);
        assert_eq!(sessions[0].project_id_hint.as_deref(), Some("project"));
    }
}

mod narrow_preflight_tests {
    use prefrontal_core::manager::store::TaskStateUpdate;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn outage_and_idle_startup_preflight_do_not_hydrate_runs() {
        use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
        static DENIED: AtomicUsize = AtomicUsize::new(0);
        let (scratch, rt, _) = crate::consent_test_support::runtime();
        let _scratch = scratch;
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_narrow_preflight".into(),
                    substrate: Some("broca".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        rt.store
            .set_task_session("bg_narrow_preflight", "preflight-session", 1, 2)
            .unwrap();
        rt.store.update_task_state("bg_narrow_preflight", &TaskStateUpdate {
            progress_json: Some(json!({"runner_outage":{"runner":"Broca","since":1,"session_id":"preflight-session"}}).to_string()),
            ..Default::default()
        }, 2, 3).unwrap();
        let task = rt.store.get_task("bg_narrow_preflight").unwrap().unwrap();
        rt.store
            .deny_sql_table_read("manager_task_run_heartbeat", &DENIED);
        assert!(rt.work.runner_outage_for_task(&task));
        assert!(rt.work.runner_outage_for_session("preflight-session"));
        assert!(!rt.work.runner_outage_for_session("missing"));
        rt.work
            .drain_startup_steers(rt.work_context().ports, "bg_narrow_preflight")
            .await;
        assert_eq!(
            DENIED.load(Ordering::SeqCst),
            0,
            "idle preflights must not attempt a full getter"
        );
        rt.store.clear_sql_fault();
        rt.store
            .update_task_state(
                "bg_narrow_preflight",
                &TaskStateUpdate {
                    progress_json: Some("{}".into()),
                    ..Default::default()
                },
                task.row_version,
                4,
            )
            .unwrap();
        assert!(
            !rt.work.runner_outage_for_task(&task),
            "a stale passed task must not retain a cleared outage"
        );
    }
}
