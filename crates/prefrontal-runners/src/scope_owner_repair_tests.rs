use super::*;
use crate::flow_read_scope::ReadScope;
use crate::scope_owner::tests::Fixture;
use prefrontal_core_store::run_scope::{NewOwnedRunScope, RunScopeOwner as StoredOwner};
use std::collections::VecDeque;
use subc_protocol::scope::ParentState;

#[derive(Debug, PartialEq, Eq)]
enum Frame {
    Sync(Vec<(String, u64)>),
    Open(String, u64),
    End(String, u64),
}

#[derive(Default)]
struct Port {
    frames: Mutex<Vec<Frame>>,
    replies: Mutex<VecDeque<Reply>>,
    end_error: Mutex<Option<ScopeCallError>>,
}

enum Reply {
    RefuseEpoch(String),
    Error(ScopeCallError),
    Pause(Arc<Notify>, Arc<Notify>),
}

fn result(record: &ScopeRecord) -> ScopeRecordResult {
    ScopeRecordResult {
        scope_ref: record.scope_ref.clone(),
        scope_epoch: record.scope_epoch,
        outcome: ScopeRecordOutcome::Created,
        code: None,
        message: None,
        version: Some(1),
        parent_state: Some(ParentState::Linked),
    }
}

fn accepted(generation: u64, scopes: &[ScopeRecord]) -> AcceptedSync {
    AcceptedSync {
        generation,
        results: scopes.iter().map(result).collect(),
        ended: vec![],
    }
}

#[async_trait]
impl ScopeSyncPort for Arc<Port> {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        let mut records: Vec<_> = scopes
            .iter()
            .map(|record| (record.scope_ref.clone(), record.scope_epoch))
            .collect();
        records.sort();
        self.frames.lock().unwrap().push(Frame::Sync(records));
        let mut accepted = accepted(generation, &scopes);
        let reply = self.replies.lock().unwrap().pop_front();
        match reply {
            Some(Reply::Error(error)) => return Err(error),
            Some(Reply::RefuseEpoch(reference)) => {
                let refused = accepted
                    .results
                    .iter_mut()
                    .find(|result| result.scope_ref == reference)
                    .unwrap();
                refused.outcome = ScopeRecordOutcome::Refused;
                refused.code = Some(crate::scope_bind_proof::EPOCH_IN_USE.into());
            }
            Some(Reply::Pause(sent, release)) => {
                sent.notify_one();
                release.notified().await;
            }
            None => {}
        }
        Ok(accepted)
    }

    async fn scope_apply(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        match change {
            RunScopeChange::Open(record) => {
                self.frames
                    .lock()
                    .unwrap()
                    .push(Frame::Open(record.scope_ref.clone(), record.scope_epoch));
                Ok(AcceptedApply {
                    generation,
                    results: vec![result(&record)],
                    end_results: vec![],
                    ended: vec![],
                })
            }
            RunScopeChange::End(end) => {
                self.frames
                    .lock()
                    .unwrap()
                    .push(Frame::End(end.scope_ref, end.scope_epoch));
                Err(self
                    .end_error
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or(ScopeCallError::Timeout))
            }
        }
    }
}

fn owner(fixture: &Fixture, port: &Arc<Port>) -> Arc<ScopeOwner<Arc<Port>>> {
    let mut owner = ScopeOwner::new(fixture.store().clone(), port.clone(), PREFRONTAL_MODULE_ID)
        .with_scope_apply_supported(true)
        .with_clock(|| 5_000);
    owner.coordinator = Arc::new(PublicationCoordinator::default());
    Arc::new(owner)
}

fn seed(owner: &ScopeOwner<Arc<Port>>, connection: u64, scopes: Vec<ScopeRecord>) {
    owner.begin_scope_reconnect(connection);
    let reply = accepted(owner.next_generation(5_001), &scopes);
    owner
        .seed_reconnected_scope_sync(connection, scopes, reply)
        .unwrap();
}

fn input_run(fixture: &Fixture, id: &str, parent: &ScopeRecord) {
    fixture
        .store()
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: id.into(),
            outer_call_key: None,
            owner: StoredOwner::Head("agent_head".into()),
            invoking_ref: parent.scope_ref.clone(),
            invoking_epoch: parent.scope_epoch,
            expires_at_ms: 30_000,
            catalog_json: "[]".into(),
        })
        .unwrap();
    fixture.store().start_run_scope(id).unwrap();
}

#[tokio::test]
async fn repair_omission_settles_lost_flush_only_after_acceptance() {
    let fixture = Fixture::new("repair-omission");
    fixture.add_head("agent_head", "broca", "head");
    let port = Arc::new(Port::default());
    let owner = owner(&fixture, &port);
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    let head = owner.resume_scope_records().unwrap().pop().unwrap();
    input_run(&fixture, "ended-after-snapshot", &head);
    input_run(&fixture, "ended-before-snapshot", &head);
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    fixture
        .store()
        .end_run_scope("ended-before-snapshot")
        .unwrap();
    let hook: Vec<_> = owner
        .resume_scope_records()
        .unwrap()
        .into_iter()
        .filter(|record| record.scope_ref != "run:ended-before-snapshot")
        .collect();
    port.frames.lock().unwrap().clear();
    seed(&owner, 1, hook.clone());
    assert_eq!(
        owner.synced_view().borrow().scopes,
        hook.iter()
            .map(|record| (record.scope_ref.clone(), record.scope_epoch))
            .collect()
    );
    assert!(owner.synced_view().borrow().refused.is_empty());
    assert!(
        fixture
            .store()
            .owned_run_scope("ended-before-snapshot")
            .unwrap()
            .unwrap()
            .end_settled
    );
    {
        let state = owner.state.lock().unwrap();
        assert!(state.connection_registered);
        assert_eq!(state.pending_sync_cause, Some(FullSyncCause::Reconnect));
        assert!(state.last_accepted.is_none());
    }
    fixture
        .store()
        .end_run_scope("ended-after-snapshot")
        .unwrap();
    owner.mark_scope_reconnect_ready(1);
    port.replies
        .lock()
        .unwrap()
        .push_back(Reply::Error(ScopeCallError::Timeout));
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Deferred(_)
    ));
    assert_eq!(
        fixture.store().unsettled_owned_run_scopes().unwrap().len(),
        1
    );
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    assert!(fixture
        .store()
        .unsettled_owned_run_scopes()
        .unwrap()
        .is_empty());
    assert_eq!(owner.sync_once(5_000).await, SyncOutcome::Unchanged);
    let live = vec![(head.scope_ref, head.scope_epoch)];
    assert_eq!(
        *port.frames.lock().unwrap(),
        vec![
            Frame::End("run:ended-after-snapshot".into(), 1),
            Frame::Sync(live.clone()),
            Frame::Sync(live),
        ]
    );
}

#[tokio::test]
async fn partial_repair_releases_applied_epoch_but_not_the_refused_head() {
    let fixture = Fixture::new("partial-repair");
    let port = Arc::new(Port::default());
    let owner = owner(&fixture, &port);
    let head = ScopeRecord::new("busy-head", 1, ScopeKind::Head).with_expires_at_ms(Some(30_000));
    seed(&owner, 1, vec![head.clone()]);
    owner.mark_scope_reconnect_ready(1);
    {
        let mut live = owner.coordinator.routing_operations.lock().unwrap();
        let mut replacement = head;
        replacement.scope_epoch = 2;
        live.insert("busy-head".into(), replacement);
        live.insert(
            "new-operation".into(),
            ScopeRecord::new("new-operation", 1, ScopeKind::Ephemeral)
                .with_expires_at_ms(Some(30_000)),
        );
    }
    port.replies
        .lock()
        .unwrap()
        .push_back(Reply::RefuseEpoch("busy-head".into()));
    assert!(
        matches!(owner.sync_once(5_000).await, SyncOutcome::Sent { refused, .. } if refused.len() == 1)
    );
    assert_eq!(
        owner.synced_view().borrow().scopes.get("busy-head"),
        Some(&1)
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    owner
        .wait_reconnect_scope_publication("new-operation", 1, deadline)
        .await
        .unwrap();
    for epoch in [1, 2] {
        let mut wait =
            Box::pin(owner.wait_reconnect_scope_publication("busy-head", epoch, deadline));
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(wait.as_mut().poll(cx).is_pending()))
                .await
        );
    }
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    owner
        .wait_reconnect_scope_publication("busy-head", 2, deadline)
        .await
        .unwrap();
    assert_eq!(
        *port.frames.lock().unwrap(),
        vec![
            Frame::Sync(vec![("busy-head".into(), 2), ("new-operation".into(), 1)]),
            Frame::Sync(vec![("busy-head".into(), 2), ("new-operation".into(), 1)]),
        ]
    );
}

#[tokio::test]
async fn repair_authority_failure_after_deferral_and_unsupported_report_once() {
    for (error, expected) in [
        (
            ScopeCallError::Refused {
                code: SCOPE_SYNC_NOT_AUTHORITY.into(),
                message: "test refusal".into(),
                detail: None,
            },
            UnscopedReason::NotAuthority,
        ),
        (
            ScopeCallError::NotSupported { op: "scope.sync" },
            UnscopedReason::NotSupported,
        ),
    ] {
        let fixture = Fixture::new("repair-failure");
        let port = Arc::new(Port::default());
        let owner = owner(&fixture, &port);
        let decisions = Arc::new(Mutex::new(Vec::new()));
        owner.set_scope_reconnect_failure_handler({
            let decisions = decisions.clone();
            move |generation, reason| decisions.lock().unwrap().push((generation, reason))
        });
        seed(&owner, 7, vec![]);
        owner.mark_scope_reconnect_ready(7);
        port.replies
            .lock()
            .unwrap()
            .extend([Reply::Error(ScopeCallError::Timeout), Reply::Error(error)]);
        assert!(matches!(
            owner.sync_once(5_000).await,
            SyncOutcome::Deferred(_)
        ));
        assert!(decisions.lock().unwrap().is_empty());
        assert_eq!(
            owner.sync_once(5_000).await,
            SyncOutcome::Unscoped(expected)
        );
        assert!(matches!(
            owner.sync_once(5_000).await,
            SyncOutcome::Deferred(_)
        ));
        assert_eq!(*decisions.lock().unwrap(), [(7, expected)]);
        assert_eq!(
            *port.frames.lock().unwrap(),
            [Frame::Sync(vec![]), Frame::Sync(vec![])]
        );
    }
}

#[tokio::test]
async fn ready_run_opens_wait_without_the_lock_until_repair_acceptance() {
    let fixture = Fixture::new("repair-open");
    fixture.add_head("agent_head", "broca", "head");
    let port = Arc::new(Port::default());
    let owner = owner(&fixture, &port);
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    let hook = owner.resume_scope_records().unwrap();
    let parent = ScopeParent::new(
        reserved(PREFRONTAL_MODULE_ID),
        hook[0].scope_ref.clone(),
        hook[0].scope_epoch,
    );
    port.frames.lock().unwrap().clear();
    owner.begin_scope_reconnect(1);
    let deadline = Instant::now() + Duration::from_secs(10);
    let provider = reserved("basal");
    let first = ReadScope::for_tool(
        Some(owner.clone()),
        &provider,
        "flow",
        parent.clone(),
        Default::default(),
        "first",
        30_000,
        deadline,
    );
    let second = ReadScope::for_tool(
        Some(owner.clone()),
        &provider,
        "flow",
        parent.clone(),
        Default::default(),
        "second",
        30_000,
        deadline,
    );
    let mut opens = Box::pin(async { tokio::join!(first, second) });
    assert!(
        std::future::poll_fn(|cx| std::task::Poll::Ready(opens.as_mut().poll(cx).is_pending()))
            .await
    );
    let expired = ReadScope::for_tool(
        Some(owner.clone()),
        &provider,
        "flow",
        parent,
        Default::default(),
        "expired",
        30_000,
        Instant::now(),
    )
    .await;
    assert!(expired.is_err());
    assert!(owner.coordinator.publication.try_lock().is_ok());
    assert!(owner.coordinator.flow_reads.lock().unwrap().is_empty());
    let hook_reply = accepted(owner.next_generation(5_001), &hook);
    owner
        .seed_reconnected_scope_sync(1, hook.clone(), hook_reply)
        .unwrap();
    owner.mark_scope_reconnect_ready(1);
    let sent = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    port.replies
        .lock()
        .unwrap()
        .push_back(Reply::Pause(sent.clone(), release.clone()));
    let sync = tokio::spawn({
        let owner = owner.clone();
        async move { owner.sync_once(5_000).await }
    });
    tokio::time::timeout_at(deadline, sent.notified())
        .await
        .unwrap();
    assert!(
        std::future::poll_fn(|cx| std::task::Poll::Ready(opens.as_mut().poll(cx).is_pending()))
            .await
    );
    assert!(owner.coordinator.publication.try_lock().is_ok());
    let repair = Frame::Sync(vec![(hook[0].scope_ref.clone(), hook[0].scope_epoch)]);
    assert_eq!(*port.frames.lock().unwrap(), [repair]);
    release.notify_one();
    assert!(matches!(sync.await.unwrap(), SyncOutcome::Sent { .. }));
    let (first, second) = tokio::time::timeout_at(deadline, opens).await.unwrap();
    let first = first.unwrap().unwrap();
    let second = second.unwrap().unwrap();
    assert!(
        matches!(port.frames.lock().unwrap().as_slice(), [Frame::Sync(_), Frame::Open(a, 1), Frame::Open(b, 1)]
        if [a.as_str(), b.as_str()].contains(&"flow-read/first") && [a.as_str(), b.as_str()].contains(&"flow-read/second"))
    );
    drop((first, second));
}

#[tokio::test]
async fn a_late_repair_reply_cannot_seed_a_later_generation() {
    let fixture = Fixture::new("repair-cut-again");
    let port = Arc::new(Port::default());
    let owner = owner(&fixture, &port);
    seed(&owner, 1, vec![]);
    owner.mark_scope_reconnect_ready(1);
    let record =
        ScopeRecord::new("ended-in-gap", 1, ScopeKind::Ephemeral).with_expires_at_ms(Some(30_000));
    owner
        .coordinator
        .routing_operations
        .lock()
        .unwrap()
        .insert(record.scope_ref.clone(), record);
    let sent = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    port.replies
        .lock()
        .unwrap()
        .push_back(Reply::Pause(sent.clone(), release.clone()));
    let old = tokio::spawn({
        let owner = owner.clone();
        async move { owner.sync_once(5_000).await }
    });
    tokio::time::timeout(Duration::from_secs(5), sent.notified())
        .await
        .unwrap();
    owner.coordinator.routing_operations.lock().unwrap().clear();
    seed(&owner, 2, vec![]);
    owner.mark_scope_reconnect_ready(2);
    release.notify_one();
    assert!(matches!(old.await.unwrap(), SyncOutcome::Deferred(_)));
    assert!(owner.resume_scope_records().unwrap().is_empty());
    assert!(owner.synced_view().borrow().scopes.is_empty());
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(owner.sync_once(5_000).await, SyncOutcome::Unchanged);
    assert_eq!(
        *port.frames.lock().unwrap(),
        [
            Frame::Sync(vec![("ended-in-gap".into(), 1)]),
            Frame::Sync(vec![])
        ]
    );
}

#[tokio::test]
async fn repair_end_flush_does_not_repeat_a_busy_end() {
    let fixture = Fixture::new("repair-busy-end");
    fixture.add_head("agent_head", "broca", "head");
    let port = Arc::new(Port::default());
    let owner = owner(&fixture, &port);
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    let head = owner.resume_scope_records().unwrap().pop().unwrap();
    input_run(&fixture, "busy", &head);
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    port.frames.lock().unwrap().clear();
    seed(&owner, 1, owner.resume_scope_records().unwrap());
    fixture.store().end_run_scope("busy").unwrap();
    *port.end_error.lock().unwrap() = Some(ScopeCallError::Refused {
        code: SCOPE_BUSY.into(),
        message: "test refusal".into(),
        detail: None,
    });
    owner.mark_scope_reconnect_ready(1);
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    assert!(fixture
        .store()
        .unsettled_owned_run_scopes()
        .unwrap()
        .is_empty());
    assert_eq!(
        *port.frames.lock().unwrap(),
        [
            Frame::End("run:busy".into(), 1),
            Frame::Sync(vec![(head.scope_ref, head.scope_epoch)])
        ]
    );
}

#[test]
fn hook_acceptance_seeds_carrier_fallback_from_the_exact_wire_records() {
    let fixture = Fixture::new("repair-carrier-seed");
    let port = Arc::new(Port::default());
    let owner = owner(&fixture, &port);
    seed(
        &owner,
        1,
        vec![ScopeRecord::new("head", 1, ScopeKind::Head)],
    );
    {
        let mut state = owner.state.lock().unwrap();
        state.rich_ui_carrier = Some("viewer".into());
        state.rich_ui_listed.insert(
            "head".into(),
            ScopeCarrier::new(reserved("viewer"))
                .with_targets(Some(vec!["held".into(), "unaccepted".into()])),
        );
        state.awaited_work_listed.insert(
            "head".into(),
            (1, ["accepted".to_owned(), "other".to_owned()].into()),
        );
        state.failing = true;
    }
    let hook = vec![
        ScopeRecord::new("head", 1, ScopeKind::Head).with_carriers(vec![
            ScopeCarrier::new(reserved("viewer")).with_targets(Some(vec!["held".into()])),
            ScopeCarrier::new(reserved("accepted"))
                .with_targets(Some(vec![PREFRONTAL_MODULE_ID.into()])),
        ]),
    ];
    seed(&owner, 2, hook.clone());
    assert_eq!(owner.resume_scope_records().unwrap(), hook);
    let state = owner.state.lock().unwrap();
    assert_eq!(
        state.rich_ui_listed["head"].targets.as_deref().unwrap(),
        ["held"]
    );
    assert_eq!(
        state.awaited_work_listed["head"].1,
        std::collections::BTreeSet::from(["accepted".to_owned()])
    );
    assert!(!state.failing);
    assert_eq!(state.pending_sync_cause, Some(FullSyncCause::Reconnect));
    assert_eq!(owner.coordinator.connections.load(Ordering::Acquire), 2);
}

/// After an update of the daemon in place, each scoped request is checked
/// against the scopes known to be live. Quick chats were missing there, so
/// every chat opened after such an update was refused as ended.
#[tokio::test]
async fn a_quick_chat_opened_after_a_daemon_update_is_live_until_it_is_deleted() {
    let fixture = Fixture::new("quick-chat-after-update");
    let port = Arc::new(Port::default());
    let mut owner = owner(&fixture, &port);
    Arc::get_mut(&mut owner).unwrap().scope_workdir_supported = true;
    seed(&owner, 1, vec![]);
    owner.mark_scope_reconnect_ready(1);
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));

    crate::scope_owner::tests::quick_sessions::reserve(&fixture, "one", "broca", "broca");
    let publication = |epoch| {
        let selector = subc_client_rs::ScopeSelector::new(
            reserved(PREFRONTAL_MODULE_ID),
            "scope-one".to_owned(),
            Some(epoch),
        );
        owner.publication(&selector)
    };
    assert_eq!(publication(1), Publication::Pending);
    assert!(matches!(
        owner.sync_once(5_000).await,
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(publication(1), Publication::Current);
    assert_eq!(publication(2), Publication::Ended);

    fixture.store().retire_quick_session_scope("one").unwrap();
    assert_eq!(publication(1), Publication::Ended);
}
