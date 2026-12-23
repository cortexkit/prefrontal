use super::*;
use crate::fetch_plan::preflight::PreflightPort;
use std::sync::atomic::AtomicUsize;

#[derive(Clone, Copy)]
enum Stale {
    Removed,
    ChangedEpoch,
}

#[derive(Clone, Copy)]
enum Preflight {
    Repository,
    LaneProviders,
}

#[tokio::test]
async fn detached_reader_preflight_refuses_a_removed_scope_after_pool_contention() {
    assert_stale_scope_refused(Stale::Removed).await;
}

#[tokio::test]
async fn detached_reader_preflight_refuses_a_changed_epoch_after_pool_contention() {
    assert_stale_scope_refused(Stale::ChangedEpoch).await;
}

async fn assert_stale_scope_refused(stale: Stale) {
    tokio::join!(
        assert_preflight_stops(stale, Preflight::Repository),
        assert_preflight_stops(stale, Preflight::LaneProviders),
    );
}

async fn assert_preflight_stops(stale: Stale, preflight: Preflight) {
    let manager = sidekick_event_runner(Duration::ZERO, Duration::ZERO, "unused").runtime();
    let root = manager.core_ctx.project_root.clone();
    let (call, stop) = backend_call(&manager, root.clone(), Vec::new());
    bind_caller_scope(&manager, &call.caller_session);
    let mut backend = test_backend(manager.clone(), &call, stop);
    let scope = backend
        .session_scope(
            "sidekick-preflight-recovery",
            SessionKind {
                slot: Slot {
                    task: 1,
                    lane: Lane::Map,
                    group: None,
                },
                attempt: 1,
            },
            &root,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
    let original = scope.selector.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let provider_calls = Arc::new(AtomicUsize::new(0));
    Arc::get_mut(&mut backend.shared).unwrap().preflight_probe = Some(Arc::new(
        recovery_read::PreflightProbe {
            read: Box::new({
                let expected_ref = original.scope_ref.clone();
                let expected_epoch = original.scope_epoch.unwrap();
                let attempts = attempts.clone();
                move |scope_ref| {
                    assert_eq!(scope_ref, expected_ref);
                    if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        let held = manager.store.exhaust_read_pool_for_test();
                        let failed = manager.store.session_scope_for_ref(scope_ref);
                        assert!(failed
                            .as_ref()
                            .is_err_and(|error| error.read_pool_exhausted()));
                        drop(held);
                        // Change the row only after the first checkout failed.
                        let update = match stale {
                            Stale::Removed => "UPDATE session_scope SET removed_at = 1 WHERE scope_ref = ?1",
                            Stale::ChangedEpoch => "UPDATE session_scope SET scope_epoch = scope_epoch + 1 WHERE scope_ref = ?1",
                        };
                        let db = rusqlite::Connection::open(&manager.core_ctx.sqlite_path).unwrap();
                        assert_eq!(db.execute(update, [scope_ref]).unwrap(), 1);
                        return failed;
                    }
                    let result = manager.store.session_scope_for_ref(scope_ref);
                    let row = result.as_ref().unwrap().as_ref().unwrap();
                    match stale {
                        Stale::Removed => assert_eq!(row.removed_at, Some(1)),
                        Stale::ChangedEpoch => assert_eq!(row.scope_epoch, expected_epoch + 1),
                    }
                    result
                }
            }),
            provider_calls: provider_calls.clone(),
        },
    ));

    let deadline = Some(tokio::time::Instant::now() + SETUP_TIMEOUT);
    let result = match preflight {
        Preflight::Repository => backend
            .preflight_repository(
                &reader_modules(false, false),
                &root,
                &scope,
                false,
                deadline,
            )
            .await
            .map(drop),
        Preflight::LaneProviders => match backend.lane_preflighter(&scope, deadline).await {
            Err(error) => Err(error),
            Ok(mut preflighter) => {
                let _ = preflighter
                    .port_mut_for_tests()
                    .catalog("aft", &root, json!({"params": {}}))
                    .await;
                Ok(())
            }
        },
    };
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(provider_calls.load(Ordering::SeqCst), 0);
    let expected_error = match (stale, preflight) {
        (Stale::Removed, Preflight::Repository) => "session_scope_unavailable",
        (Stale::Removed, Preflight::LaneProviders) => "lane_preflight_scope_unavailable",
        (Stale::ChangedEpoch, _) => "lane_preflight_scope_epoch_changed",
    };
    assert_eq!(result.unwrap_err(), expected_error);
    assert_eq!(scope.selector.scope_ref, original.scope_ref);
    assert_eq!(scope.selector.scope_epoch, original.scope_epoch);
}
