use super::*;

impl CoexistingPort {
    pub(super) fn apply_to_daemon(
        &self,
        daemon: &mut DaemonSet,
        generation: u64,
        change: RunScopeChange,
    ) -> AcceptedApply {
        let mut ended = Vec::new();
        let (results, end_results) = match change {
            RunScopeChange::Open(record) => {
                let results = accept_all(generation, std::slice::from_ref(&record)).results;
                daemon.scopes.insert(record.scope_ref.clone(), record);
                (results, Vec::new())
            }
            RunScopeChange::End(end) => {
                use subc_protocol::scope::ScopeEndOutcome;
                let removed = daemon.scopes.remove(&end.scope_ref).is_some();
                if removed {
                    ended.push(ScopeEnded {
                        scope_ref: end.scope_ref.clone(),
                        scope_epoch: end.scope_epoch,
                    });
                }
                if let Some(other) = self.also_end_on_apply.lock().unwrap().take() {
                    daemon.scopes.remove(&other.scope_ref);
                    ended.push(other);
                }
                (
                    Vec::new(),
                    vec![ScopeEndResult::new(
                        end.scope_ref,
                        end.scope_epoch,
                        if removed {
                            ScopeEndOutcome::Ended
                        } else {
                            ScopeEndOutcome::NotLive
                        },
                    )],
                )
            }
        };
        AcceptedApply {
            generation,
            results,
            end_results,
            ended,
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn confirmed_run_open_and_end_keep_the_accepted_sync_baseline() {
    let fixture = Fixture::new("confirmed-apply-baseline");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = CoexistingPort::new(&fixture);
    let owner = Arc::new(port.owner(&fixture));
    owner.sync_once(1_000).await;
    assert_eq!(port.syncs.lock().unwrap().len(), 1);
    let run = insert_run(&fixture, "confirmed", 331_000);

    open_run(&owner, &run, 1_000).await;
    assert!(port
        .daemon
        .lock()
        .unwrap()
        .scopes
        .contains_key(&run.scope_ref));
    assert_eq!(
        owner.sync_once(1_001).await,
        SyncOutcome::Unchanged,
        "a confirmed open already updated the daemon and must not cause a full sync"
    );

    let earlier = insert_run(&fixture, "before-confirmed", 331_000);
    open_run(&owner, &earlier, 1_002).await;
    assert_eq!(
        owner.sync_once(1_003).await,
        SyncOutcome::Unchanged,
        "a newly sorted run record must not look like a changed projection"
    );
    end_run(&owner, &earlier, 1_004).await;
    {
        let daemon = port.daemon.lock().unwrap();
        assert!(!daemon.scopes.contains_key(&earlier.scope_ref));
        assert!(daemon.scopes.contains_key(&run.scope_ref));
    }
    let resume = owner.resume_image.records().unwrap();
    assert!(!resume.contains_key(&earlier.scope_ref));
    assert!(resume.contains_key(&run.scope_ref));
    assert_eq!(owner.sync_once(1_005).await, SyncOutcome::Unchanged);

    end_run(&owner, &run, 1_006).await;
    assert!(!port
        .daemon
        .lock()
        .unwrap()
        .scopes
        .contains_key(&run.scope_ref));
    assert_eq!(
        owner.sync_once(1_007).await,
        SyncOutcome::Unchanged,
        "a confirmed end already updated the daemon and must not cause a full sync"
    );
    assert_eq!(port.syncs.lock().unwrap().len(), 1);
}

#[cfg(test)]
#[tokio::test]
async fn an_apply_that_also_ends_another_scope_requires_repair() {
    let fixture = Fixture::new("apply-ends-another-scope");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = CoexistingPort::new(&fixture);
    let owner = Arc::new(port.owner(&fixture));
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "requested-end", 331_000);
    let other = insert_run(&fixture, "unexpected-end", 331_000);
    open_run(&owner, &run, 1_000).await;
    open_run(&owner, &other, 1_001).await;

    *port.also_end_on_apply.lock().unwrap() = Some(ScopeEnded {
        scope_ref: other.scope_ref.clone(),
        scope_epoch: 1,
    });
    end_run(&owner, &run, 1_002).await;
    assert!(!port
        .daemon
        .lock()
        .unwrap()
        .scopes
        .contains_key(&other.scope_ref));
    assert!(matches!(
        owner.sync_once(1_003).await,
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(port.syncs.lock().unwrap().len(), 2);
    let daemon = port.daemon.lock().unwrap();
    assert!(!daemon.scopes.contains_key(&run.scope_ref));
    assert!(daemon.scopes.contains_key(&other.scope_ref));
}

#[cfg(test)]
#[tokio::test]
async fn a_failed_end_is_repaired_by_sync_even_without_an_accepted_run_snapshot() {
    for delayed_sync_reply in [false, true] {
        let fixture = Fixture::new("failed-end-sync");
        let port = CoexistingPort::new(&fixture);
        let owner = Arc::new(port.owner(&fixture));
        owner.sync_once(1_000).await;
        let pending_reply = if delayed_sync_reply {
            fixture.add_head("agent_head", "opencode", "ses_head");
            let pause = Arc::new(Pause::default());
            *port.sync_reply_pause.lock().unwrap() = Some(pause.clone());
            let syncing = tokio::spawn({
                let owner = owner.clone();
                async move { owner.sync_once(1_000).await }
            });
            pause.reached().await;
            Some((pause, syncing))
        } else {
            None
        };
        let run = insert_run(&fixture, "failed-end", 331_000);
        open_run(&owner, &run, 1_000).await;
        {
            let _publication = owner.coordinator.lock().await;
            fixture.store().end_run_scope(&run.run_id).unwrap();
            *port.apply_error.lock().unwrap() = Some(ScopeCallError::Refused {
                code: "end_failed".into(),
                message: "injected end failure".into(),
                detail: None,
            });
            let generation = owner.next_generation(1_000);
            assert!(owner
                .apply_run_scope(
                    generation,
                    RunScopeChange::End(ScopeEnd::new(run.scope_ref.clone(), 1))
                )
                .await
                .is_err());
            fixture.store().settle_run_scope_end(&run.run_id).unwrap();
        }
        assert!(port
            .daemon
            .lock()
            .unwrap()
            .scopes
            .contains_key(&run.scope_ref));
        assert!(port.syncs.lock().unwrap().iter().all(|(_, records)| records
            .iter()
            .all(|record| record.attributes.run_id.is_none())));
        if let Some((pause, syncing)) = pending_reply {
            pause.release();
            assert!(matches!(syncing.await.unwrap(), SyncOutcome::Sent { .. }));
        }
        assert!(
            matches!(owner.sync_once(1_000).await, SyncOutcome::Sent { .. }),
            "a failed end cannot be hidden by Unchanged, including after a delayed sync reply"
        );
        assert!(!port
            .daemon
            .lock()
            .unwrap()
            .scopes
            .contains_key(&run.scope_ref));
        assert_eq!(
            owner.synced_view().borrow().last_sync_outcome,
            LastSyncOutcome::Accepted
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn an_unconfirmed_open_is_repaired_by_sync_instead_of_unchanged() {
    let fixture = Fixture::new("unconfirmed-open-sync");
    let port = CoexistingPort::new(&fixture);
    let lines = Arc::new(Mutex::new(Vec::new()));
    let owner = Arc::new(port.owner(&fixture).with_log(logged(&lines)));
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "unconfirmed", 331_000);
    let pause = Arc::new(Pause::default());
    *port.apply_reply_pause.lock().unwrap() = Some(pause.clone());
    let opening = tokio::spawn({
        let owner = owner.clone();
        let run = run.clone();
        async move {
            let _publication = owner.coordinator.lock().await;
            let generation = owner.next_generation(1_000);
            owner
                .apply_run_scope(
                    generation,
                    RunScopeChange::Open(run_scope_record(&run).unwrap()),
                )
                .await
        }
    });
    pause.reached().await;
    assert!(port
        .daemon
        .lock()
        .unwrap()
        .scopes
        .contains_key(&run.scope_ref));
    opening.abort();
    assert!(opening.await.unwrap_err().is_cancelled());
    fixture.store().end_run_scope(&run.run_id).unwrap();
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { scopes: 0, .. }
    ));
    assert!(port.daemon.lock().unwrap().scopes.is_empty());
    assert_eq!(port.syncs.lock().unwrap().len(), 2);
    assert!(lines.lock().unwrap().iter().any(|line| {
        line.contains("scope.sync sending") && line.contains("cause=uncertain_apply")
    }));
}

#[cfg(test)]
#[tokio::test]
async fn four_accepted_applies_overtaking_a_sync_leave_readiness_accepted() {
    let fixture = Fixture::new("apply-contention-readiness");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = CoexistingPort::new(&fixture);
    let owner = Arc::new(port.owner(&fixture));
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "overtaking", 331_000);
    open_run(&owner, &run, 1_000).await;
    // An independent projection change keeps this test exercising applies
    // that overtake an in-flight full sync.
    fixture.add_head("agent_other", "opencode", "ses_other");
    let mut pause = Arc::new(Pause::default());
    *port.sync_pause.lock().unwrap() = Some(pause.clone());
    let syncing = tokio::spawn({
        let owner = owner.clone();
        async move { owner.sync_once(1_000).await }
    });
    pause.reached().await;
    for index in 0..4 {
        {
            let _publication = owner.coordinator.lock().await;
            let generation = owner.next_generation(1_000);
            owner
                .apply_run_scope(
                    generation,
                    RunScopeChange::Open(run_scope_record(&run).unwrap()),
                )
                .await
                .unwrap();
        }
        assert!(owner.synced_view().borrow().run_scopes_ready());
        if index < 3 {
            let next = Arc::new(Pause::default());
            *port.sync_pause.lock().unwrap() = Some(next.clone());
            pause.release();
            next.reached().await;
            pause = next;
        } else {
            pause.release();
        }
    }
    assert!(matches!(
        syncing.await.unwrap(),
        SyncOutcome::Sent { scopes: 3, .. }
    ));
    assert_eq!(port.stale_syncs.load(Ordering::SeqCst), 4);
    assert_eq!(port.syncs.lock().unwrap().len(), 6);
    assert_eq!(
        owner.synced_view().borrow().last_sync_outcome,
        LastSyncOutcome::Accepted
    );
    assert!(owner.synced_view().borrow().run_scopes_ready());
}

/// If the daemon can't yet confirm that core may publish the scope, it answers
/// `busy` and applies nothing. Core retries the same generation after a short
/// backoff, up to the retry budget.
#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn a_busy_run_apply_is_retried_with_the_same_generation_until_the_budget() {
    let fixture = Fixture::new("busy-apply");
    let port = CoexistingPort::new(&fixture);
    let owner = port.owner(&fixture);
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "busy", 331_000);
    let busy = || ScopeCallError::Refused {
        code: SCOPE_BUSY.into(),
        message: "launch standing not confirmed".into(),
        detail: None,
    };
    let change = RunScopeChange::Open(run_scope_record(&run).unwrap());
    {
        let _publication = owner.coordinator.lock().await;
        *port.apply_errors.lock().unwrap() = vec![busy(), busy()];
        let generation = owner.next_generation(1_000);
        owner
            .apply_run_scope(generation, change.clone())
            .await
            .unwrap();
        let applies = port.applies.lock().unwrap();
        assert_eq!(applies.len(), 3);
        assert!(applies.iter().all(|(sent, _)| *sent == generation));
    }
    let _publication = owner.coordinator.lock().await;
    *port.apply_errors.lock().unwrap() = (0..64).map(|_| busy()).collect();
    let started = tokio::time::Instant::now();
    let generation = owner.next_generation(1_000);
    assert!(matches!(owner.apply_run_scope(generation, change).await,
        Err(error) if error.code() == Some(SCOPE_BUSY)));
    assert!(started.elapsed() <= BUSY_RETRY_BUDGET);
}
