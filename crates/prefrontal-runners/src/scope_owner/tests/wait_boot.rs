use super::*;

/// A sender waiting for its worker's scope is released by the sync that
/// applies it, not before; the record's epoch must match.
// Paused time: the 50 ms head start and both bounds are virtual, so a loaded
// runner cannot finish the sync window early or late.
#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn a_sender_waits_for_the_sync_that_applies_its_scope() {
    let fixture = Fixture::new("wait-synced");
    fixture.launch("bg_wait", "ses_none", Some("broca"));
    let worker = fixture.task_ref("bg_wait");
    let port = Arc::new(FakePort::default());
    let owner = Arc::new(fixture.owner(&port));
    let view = owner.synced_view();
    let waiting = tokio::spawn({
        let worker = worker.clone();
        async move { wait_until_synced(view, &worker, 1, Duration::from_secs(5)).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "nothing synced yet");
    owner.sync_once(1_000).await;
    assert_eq!(waiting.await.unwrap(), Ok(()));
    // Another epoch of the same ref is not what the daemon holds.
    assert_eq!(
        wait_until_synced(owner.synced_view(), &worker, 2, Duration::from_millis(50)).await,
        Err(ScopeWaitError::Timeout)
    );
}

#[cfg(test)]
#[tokio::test]
async fn a_refused_record_or_an_unscoped_daemon_refuses_the_wait_at_once() {
    let fixture = Fixture::new("wait-refused");
    fixture.launch("bg_refused", "ses_none", Some("broca"));
    let worker = fixture.task_ref("bg_refused");
    let refused_port = Arc::new(FakePort::default().reply(Ok(AcceptedSync {
        generation: 1,
        results: vec![ScopeRecordResult {
            scope_ref: worker.clone(),
            scope_epoch: 1,
            outcome: ScopeRecordOutcome::Refused,
            code: Some("scope_parent_ended".into()),
            message: None,
            version: None,
            parent_state: None,
        }],
        ended: Vec::new(),
    })));
    let owner = fixture.owner(&refused_port);
    owner.sync_once(1_000).await;
    assert_eq!(
        wait_until_synced(owner.synced_view(), &worker, 1, Duration::from_secs(5)).await,
        Err(ScopeWaitError::Refused {
            code: "scope_parent_ended".into()
        })
    );

    let unsupported = Arc::new(FakePort::default().reply(Err(ScopeCallError::NotSupported {
        op: "scope.sync".into(),
    })));
    let owner = fixture.owner(&unsupported);
    owner.sync_once(1_000).await;
    assert_eq!(
        wait_until_synced(owner.synced_view(), &worker, 1, Duration::from_secs(5)).await,
        Err(ScopeWaitError::Unscoped(UnscopedReason::NotSupported))
    );
}

#[cfg(test)]
#[test]
fn other_scope_builders_cannot_enter_the_flow_read_namespace() {
    let fixture = Fixture::new("scope-namespaces");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.launch("flow-read/task", "ses_head", Some("opencode"));
    let task = fixture.store().get_task("flow-read/task").unwrap().unwrap();
    fixture
        .store()
        .set_task_session("flow-read/task", "ses_worker", task.row_version, 20)
        .unwrap();
    fixture
        .store()
        .reconcile_session_scopes(25, UNSETTLED_WORKER_SCOPE_IDLE_MS)
        .unwrap();
    let sessions = fixture.store().list_live_session_scopes().unwrap();
    assert_eq!(sessions.len(), 2);
    for session in &sessions {
        for record in [
            scope_record(session, CORE),
            consent_scope_record(session, CORE, None),
        ] {
            assert_eq!(record.scope_ref.len(), 32);
            assert!(record
                .scope_ref
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit()));
        }
    }
    let head = sessions
        .iter()
        .find(|s| s.kind == SessionScopeKind::Head)
        .unwrap();
    for id in ["flow-read/forged", "/flow-read/forged", "flow-read/"] {
        let run = fixture
            .store()
            .insert_owned_run_scope(&prefrontal_core_store::run_scope::NewOwnedRunScope {
                run_id: id.into(),
                outer_call_key: None,
                owner: prefrontal_core_store::run_scope::RunScopeOwner::Head("agent_head".into()),
                invoking_ref: head.scope_ref.clone(),
                invoking_epoch: head.scope_epoch,
                expires_at_ms: 10_000,
                catalog_json: "[]".into(),
            })
            .unwrap()
            .row;
        let record = run_scope_record(&run).unwrap();
        assert_eq!(record.scope_ref, format!("run:{id}"));
        assert!(!record.scope_ref.starts_with("flow-read/"));
    }
}

#[cfg(test)]
#[tokio::test]
async fn no_run_scope_without_expiry_reaches_the_daemon() {
    let fixture = Fixture::new("required-run-expiry");
    let port = CoexistingPort::new(&fixture);
    let owner = port.owner(&fixture);
    let run = insert_run(&fixture, "missing-expiry", 100_000);
    let mut record = run_scope_record(&run).unwrap();
    record.expires_at_ms = None;
    let _publication = owner.coordinator.lock().await;
    let result = owner
        .apply_run_scope(owner.next_generation(1_000), RunScopeChange::Open(record))
        .await;
    assert!(result.is_err());
    assert!(port.applies.lock().unwrap().is_empty());
}

/// After a restart with a codemode run still open, the daemon refuses
/// scope.apply until this connection's first full sync. The first pass
/// must still publish: the full set omits the finished run, which ends it,
/// and the next pass settles its end. Deferring the sync on the refused
/// end would leave every head and worker unpublished.
#[cfg(test)]
#[tokio::test]
async fn boot_publishes_the_full_set_before_ending_old_runs() {
    let mut fixture = Fixture::new("boot-run-cleanup");
    let run = insert_run(&fixture, "old-process", 100_000);
    fixture.store().start_run_scope(&run.run_id).unwrap();
    fixture.reopen();
    fixture.store().restart_run_scopes().unwrap();
    let port = CoexistingPort::new(&fixture);
    port.require_sync_before_apply
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let owner = port.owner(&fixture);
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    {
        let syncs = port.syncs.lock().unwrap();
        assert_eq!(syncs.len(), 1);
        assert!(syncs[0]
            .1
            .iter()
            .all(|scope| scope.attributes.run_id.is_none()));
    }
    assert_eq!(
        fixture.store().unsettled_owned_run_scopes().unwrap().len(),
        1,
        "the refused end stays unsettled until a pass after the sync"
    );
    owner.sync_once(2_000).await;
    let applies = port.applies.lock().unwrap();
    assert!(applies.iter().any(
        |(_, change)| matches!(change, RunScopeChange::End(end) if end.scope_ref == run.scope_ref)
    ));
    assert!(fixture
        .store()
        .unsettled_owned_run_scopes()
        .unwrap()
        .is_empty());
}

/// Without scope.apply the old run's end can never be sent, but the full
/// sync still goes out and leaves the run out of the set.
#[cfg(test)]
#[tokio::test]
async fn boot_without_scope_apply_still_publishes_the_full_set() {
    let mut fixture = Fixture::new("boot-run-cleanup-unsupported");
    let run = insert_run(&fixture, "old-process", 100_000);
    fixture.store().start_run_scope(&run.run_id).unwrap();
    fixture.reopen();
    fixture.store().restart_run_scopes().unwrap();
    let port = CoexistingPort::new(&fixture);
    let owner = port.owner(&fixture).with_scope_apply_supported(false);
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    assert!(port.applies.lock().unwrap().is_empty());
    assert!(port.syncs.lock().unwrap()[0]
        .1
        .iter()
        .all(|scope| scope.attributes.run_id.is_none()));
}

// Paused time: the timeout fires at its 100 ms bound on the tokio clock, so the
// elapsed check measures the bound rather than the runner's load.
#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn a_scope_never_synced_times_out_within_the_bound() {
    let fixture = Fixture::new("wait-timeout");
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    let started = tokio::time::Instant::now();
    assert_eq!(
        wait_until_synced(
            owner.synced_view(),
            "unknown",
            1,
            Duration::from_millis(100)
        )
        .await,
        Err(ScopeWaitError::Timeout)
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(100) && elapsed < Duration::from_secs(2),
        "{elapsed:?}"
    );
}
