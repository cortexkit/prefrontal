use std::time::Duration;

use serde_json::json;
use subc_client_rs::{HealthReport, HealthStatus, ModuleHandler};
use tokio::time::{advance, Instant};

use super::{health, Decision, Failure, Lifecycle, LockRecovery, Phase, ResumeScopeSync};

const WINDOW: Duration = Duration::from_secs(30);

fn announce(lifecycle: &Lifecycle) -> u64 {
    lifecycle
        .notice(Instant::now() + WINDOW, |_| Ok(()))
        .expect("the notice should open a gap")
}

#[tokio::test(start_paused = true)]
async fn health_check_adds_only_reconnect_cause_until_both_ready_facts_hold() {
    use std::sync::atomic::Ordering;

    for (settings_first, status, detail) in [
        (false, HealthStatus::Ok, None),
        (
            true,
            HealthStatus::Failing,
            Some("process lock is poisoned"),
        ),
        (
            false,
            HealthStatus::Degraded,
            Some("local recovery is stalled"),
        ),
    ] {
        let (handler, _root) = crate::bind_identity_tests::initialized_handler_at();
        let lifecycle = &handler.inner.live_upgrade;
        let metrics = Some(json!({"existing": 1}));
        let summary = Some(detail.unwrap_or("Module health is normal").to_owned());
        *handler.inner.health_cache.latest.lock().unwrap() = Some((
            crate::now_ms() as i64,
            HealthReport {
                status,
                detail: detail.map(str::to_owned),
                metrics: metrics.clone(),
                summary: summary.clone(),
            }
            .into(),
        ));
        // Keep the independent cached condition constant across the gap.
        handler
            .inner
            .health_cache
            .refresher_started
            .store(true, Ordering::Relaxed);

        let retiring = announce(lifecycle);
        for phase in 0..4 {
            if phase == 1 {
                assert!(lifecycle.cut(&mut lifecycle.lock(), retiring));
            }
            if phase == 2 {
                lifecycle.lock().gap.as_mut().unwrap().phase = Phase::HookSent(ResumeScopeSync {
                    generation: 1,
                    scopes: vec![],
                });
            }
            if phase == 3 {
                let mut state = lifecycle.lock();
                let gap = state.gap.as_mut().unwrap();
                if settings_first {
                    gap.user_settings_applied = true;
                } else {
                    gap.phase = Phase::ScopeAccepted;
                }
                lifecycle.make_ready(&mut state);
            }
            let report = handler.health().await;
            let expected = match detail {
                Some(detail) => format!("{detail}; {}", health::RECONNECTING_DETAIL),
                None => health::RECONNECTING_DETAIL.to_owned(),
            };
            assert_eq!(
                report.detail.as_deref(),
                Some(expected.as_str()),
                "phase {phase}"
            );
            assert_eq!(
                report.status,
                if status == HealthStatus::Ok {
                    HealthStatus::Degraded
                } else {
                    status
                }
            );
            assert_eq!(report.metrics, metrics);
            if status == HealthStatus::Ok {
                assert_eq!(
                    report.summary.as_deref(),
                    Some("Reconnecting after an update of the CortexKit service.")
                );
            } else {
                assert_eq!(report.summary, summary);
            }
            advance(Duration::from_secs(1)).await;
        }
        {
            let mut state = lifecycle.lock();
            let gap = state.gap.as_mut().unwrap();
            gap.user_settings_applied = true;
            gap.phase = Phase::ScopeAccepted;
            lifecycle.make_ready(&mut state);
        }
        let report = handler.health().await;
        assert_eq!(report.status, status);
        assert_eq!(report.detail.as_deref(), detail);
        assert_eq!(report.metrics, metrics);
        assert_eq!(report.summary, summary);
    }
}

#[tokio::test(start_paused = true)]
async fn real_refresher_stall_and_gap_deadline_still_surface() {
    let lifecycle = Lifecycle::default();
    let start = Instant::now();
    // Use the controlled clock to sample the age of the same cached report.
    let assessment = || {
        let elapsed_ms = start.elapsed().as_millis() as i64;
        lifecycle.augment_health(health::cached_report(
            Some((0, HealthReport::ok().into())),
            elapsed_ms,
        ))
    };
    let report = || assessment().report;
    assert_eq!(report().status, HealthStatus::Ok);
    assert!(assessment().causes.for_answer().is_none());
    assert_eq!(
        report().detail,
        None,
        "no announcement means no reconnect cause"
    );
    announce(&lifecycle);

    let recovery = LockRecovery::default();
    let exit = lifecycle.wait_for_exit(&recovery);
    tokio::pin!(exit);
    advance(Duration::from_secs(20)).await;
    assert_eq!(
        report().detail.as_deref(),
        Some(health::RECONNECTING_DETAIL)
    );
    assert!(futures_util::poll!(&mut exit).is_pending());
    assert_eq!(
        report().summary.as_deref(),
        Some("Reconnecting after an update of the CortexKit service.")
    );
    assert_eq!(
        assessment().causes.for_answer().unwrap().first().code,
        "service_reconnecting"
    );
    advance(Duration::from_millis(1)).await;
    assert_eq!(report().status, HealthStatus::Degraded);
    assert_eq!(
        report().summary.as_deref(),
        Some("Its health report has stopped updating.")
    );
    assert_eq!(
        report().detail.unwrap(),
        format!(
            "health refresher stalled: last report computed 20s ago; {}",
            health::RECONNECTING_DETAIL
        ),
    );
    assert_eq!(
        assessment()
            .causes
            .for_answer()
            .unwrap()
            .into_iter()
            .map(|cause| cause.code)
            .collect::<Vec<_>>(),
        ["health_outdated", "service_reconnecting"]
    );

    advance(Duration::from_millis(9_999)).await;
    assert_eq!(exit.await, Decision::Failure(Failure::Deadline));
}

#[tokio::test(start_paused = true)]
async fn unreadable_gap_probe_does_not_start_worker_outage_but_empty_reply_does() {
    use prefrontal_base::flow_presence::FlowPresence;
    use prefrontal_base::task_lifecycle::runner_wait;
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    use subc_protocol::FrameType;
    use subc_transport::{authenticate_server, read_frame};
    use tokio::net::{TcpListener, TcpSocket};

    use super::tests::{discovery, reply, DAEMON, KEY};

    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let core = handler.state().unwrap();
    let path = root.join("subc.json");
    let task_id = "bg_upgrade_read_gap";
    let start = Instant::now();
    let now = || 1_000_000 + start.elapsed().as_millis() as i64;
    let task = || core.store.get_task(task_id).unwrap().unwrap();
    let recorded = core
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now(),
        )
        .unwrap();
    core.store
        .set_task_session(task_id, "ses_upgrade_read_gap", recorded.row_version, now())
        .unwrap();
    core.manager.work.working_set.remember(&task());

    let lifecycle = &handler.inner.live_upgrade;
    let retiring = announce(lifecycle);
    assert!(lifecycle.cut(&mut lifecycle.lock(), retiring));
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    discovery(&path, socket.local_addr().unwrap().port());
    let flow = FlowPresence::new(path.clone(), Default::default());
    assert!(
        !flow.check().await.absent,
        "a failed dial is not absent-provider evidence"
    );
    core.manager
        .work
        .drain_runner_outages(core.manager.work_context().ports, now())
        .await;
    assert_eq!(task().task_state.as_deref(), Some("running"));
    assert!(
        runner_wait::for_task(&task()).is_none(),
        "an unreadable supervisor is not an outage observation"
    );

    advance(Duration::from_secs(1)).await;
    let listening = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    discovery(&path, listening.local_addr().unwrap().port());
    let observed_at = now();
    // Keep the cadence timestamp fixed while the real socket handshake uses wall time.
    tokio::time::resume();
    // Keep the original gap open: a successful empty read must still count.
    tokio::join!(
        core.manager
            .work
            .drain_runner_outages(core.manager.work_context().ports, observed_at),
        async {
            let (mut wire, _) = tokio::time::timeout(Duration::from_secs(5), listening.accept())
                .await
                .unwrap()
                .unwrap();
            authenticate_server(&mut wire, &KEY, &DAEMON, "test", Duration::from_secs(2))
                .await
                .unwrap();
            let request = read_frame(&mut wire).await.unwrap().unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&request.body).unwrap()["op"],
                "supervisor.list"
            );
            reply(
                &mut wire,
                request.header.ver,
                request.header.corr,
                FrameType::Response,
                json!({"result": {"modules": []}}),
            )
            .await;
        },
    );
    let observed_wait =
        runner_wait::for_task(&task()).expect("authoritative absence starts the wait");
    assert_eq!(observed_wait.since, observed_at);
    assert!(!observed_wait.noticed);
    assert_eq!(task().task_state.as_deref(), Some("running"));
}
