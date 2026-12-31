#[derive(Default)]
struct HeadRegistrationPort {
    held: std::sync::atomic::AtomicBool,
    lose_reply: std::sync::atomic::AtomicBool,
    refuse_rotation: std::sync::atomic::AtomicBool,
    epoch: AtomicU64,
    hash: Mutex<Option<String>>,
    records: Mutex<Vec<ScopeRecord>>,
    applied: Mutex<HashMap<String, ScopeRecord>>,
    syncs: Mutex<Vec<(u64, Vec<ScopeRecord>)>>,
    ended: Mutex<HashMap<String, u64>>,
}

impl HeadRegistrationPort {
    fn apply(&self, records: Vec<ScopeRecord>) -> Vec<ScopeRecordResult> {
        let old_epoch = self.epoch.load(Ordering::Acquire);
        let refuse_rotation = old_epoch > 0 && self.refuse_rotation.swap(false, Ordering::AcqRel);
        let head_epoch = records.iter().find(|record| record.kind == ScopeKind::Head)
            .filter(|record| record.scope_epoch <= old_epoch || !(refuse_rotation || record.replace_only_if_idle && self.held.load(Ordering::Acquire)))
            .map_or(old_epoch, |record| record.scope_epoch);
        records.into_iter().map(|record| {
            self.records.lock().unwrap().push(record.clone());
            let code = if !self.applied.lock().unwrap().contains_key(&record.scope_ref)
                && self.ended.lock().unwrap().get(&record.scope_ref).is_some_and(|epoch| record.scope_epoch <= *epoch) {
                Some("scope_epoch_ended")
            } else if record.kind == ScopeKind::Head && record.scope_epoch > old_epoch && refuse_rotation {
                Some("scope_workdir_not_permitted")
            } else if record.kind == ScopeKind::Head && record.replace_only_if_idle && record.scope_epoch > old_epoch && self.held.load(Ordering::Acquire) {
                Some(crate::scope_bind_proof::EPOCH_IN_USE)
            } else if record.parent.as_ref().is_some_and(|parent| parent.scope_epoch != head_epoch) {
                Some("scope_parent_not_permitted")
            } else { None };
            if code.is_none() {
                if record.kind == ScopeKind::Head {
                    self.epoch.store(record.scope_epoch, Ordering::Release);
                    *self.hash.lock().unwrap() = record.bind_proof_sha256.clone();
                }
                self.applied.lock().unwrap().insert(record.scope_ref.clone(), record.clone());
            }
            ScopeRecordResult {
                scope_ref: record.scope_ref, scope_epoch: record.scope_epoch,
                outcome: if code.is_some() { ScopeRecordOutcome::Refused } else if old_epoch == 0 { ScopeRecordOutcome::Created } else { ScopeRecordOutcome::Replaced },
                code: code.map(str::to_owned),
                message: None, version: Some(1), parent_state: None,
            }
        }).collect()
    }
}

#[tokio::test]
async fn explicitly_refused_head_registration_is_discarded_and_never_resent() {
    let (fixture, head) = registration_fixture("register-refused");
    fixture.launch("bg_live", "ses_head", None);
    let worker = fixture.store().session_scope_for_task("bg_live").unwrap().unwrap();
    let port = Arc::new(HeadRegistrationPort::default());
    let lines = Arc::new(Mutex::new(Vec::new()));
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities()).with_log(logged(&lines));
    owner.sync_once(10).await;
    let before = port.applied.lock().unwrap().clone();
    port.refuse_rotation.store(true, Ordering::Release);
    stage_registration(&fixture, &head, None);
    let outcome = owner.sync_once(15).await;
    // The worker is refused too, because its parent head was refused.
    assert!(matches!(&outcome, SyncOutcome::Sent { refused, .. } if refused.contains(&(head.scope_ref.clone(), "scope_workdir_not_permitted".to_owned()))), "{outcome:?}");
    assert!(fixture.store().pending_head_scope_registration(&head.scope_ref).unwrap().is_none());
    assert_eq!(fixture.store().session_scope_for_ref(&head.scope_ref).unwrap().unwrap(), head);
    assert_eq!(fixture.store().session_scope_for_task("bg_live").unwrap().unwrap(), worker);
    wait_until_synced(owner.synced_view(), &head.scope_ref, head.scope_epoch, Duration::from_millis(10)).await.unwrap();
    wait_until_synced(owner.synced_view(), &worker.scope_ref, worker.scope_epoch, Duration::from_millis(10)).await.unwrap();
    let resume = owner.resume_scope_records().unwrap();
    for scope_ref in [&head.scope_ref, &worker.scope_ref] {
        let record = resume.iter().find(|record| &record.scope_ref == scope_ref).unwrap();
        assert_eq!(record, &before[scope_ref]);
    }
    assert_eq!(lines.lock().unwrap().iter().filter(|line| line.contains("discarded head registration") && line.contains("scope_workdir_not_permitted")).count(), 1);
    assert!(matches!(owner.sync_once(20).await, SyncOutcome::Sent { refused, .. } if refused.is_empty()));
    assert_eq!(*port.applied.lock().unwrap(), before);
    assert_eq!(port.records.lock().unwrap().iter().filter(|record| record.scope_ref == head.scope_ref && record.scope_epoch > head.scope_epoch).count(), 1);
}

#[async_trait]
impl ScopeSyncPort for Arc<HeadRegistrationPort> {
    async fn scope_sync(&self, generation: u64, scopes: Vec<ScopeRecord>) -> Result<AcceptedSync, ScopeCallError> {
        let rotating = self.epoch.load(Ordering::Acquire) > 0 && scopes.iter().any(|record| record.kind == ScopeKind::Head && record.scope_epoch > self.epoch.load(Ordering::Acquire));
        self.syncs.lock().unwrap().push((generation, scopes.clone()));
        let refs: HashSet<_> = scopes.iter().map(|record| record.scope_ref.as_str()).collect();
        self.applied.lock().unwrap().retain(|scope_ref, record| {
            if refs.contains(scope_ref.as_str()) { return true; }
            self.ended.lock().unwrap().insert(scope_ref.clone(), record.scope_epoch);
            false
        });
        let results = self.apply(scopes);
        if rotating && self.lose_reply.swap(false, Ordering::AcqRel) {
            return Err(ScopeCallError::ConnectionClosed);
        }
        Ok(AcceptedSync { generation, results, ended: vec![] })
    }
    async fn scope_apply(&self, generation: u64, change: RunScopeChange) -> Result<AcceptedApply, ScopeCallError> {
        let RunScopeChange::Open(record) = change else { panic!("only head upserts expected") };
        let results = self.apply(vec![record]);
        if self.lose_reply.swap(false, Ordering::AcqRel) {
            return Err(ScopeCallError::ConnectionClosed);
        }
        Ok(AcceptedApply { generation, results, end_results: vec![], ended: vec![] })
    }
}

#[cfg(test)]
fn registration_owner(fixture: &Fixture, port: &Arc<HeadRegistrationPort>, capabilities: &[String]) -> ScopeOwner<Arc<HeadRegistrationPort>> {
    let capabilities = crate::scope_bind_proof::Capabilities::from_advertised(capabilities);
    let mut owner = ScopeOwner::new(Arc::clone(fixture.store()), Arc::clone(port), CORE)
        .with_scope_apply_supported(true)
        .with_bind_proof_supported(capabilities.bind_proof)
        .with_replace_if_idle_supported(capabilities.replace_if_idle);
    owner.coordinator = Arc::clone(&fixture.coordinator);
    owner
}

#[cfg(test)]
fn all_registration_capabilities() -> Vec<String> {
    vec![crate::scope_bind_proof::CAP_SCOPE_BIND_PROOF_V2.into(), crate::scope_bind_proof::CAP_SCOPE_REPLACE_IF_IDLE_V1.into()]
}

#[cfg(test)]
fn registration_fixture(label: &str) -> (Fixture, SessionScopeRow) {
    let fixture = Fixture::new(label);
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, 60_000).unwrap();
    let row = fixture.store().session_scope_for_agent("agent_head").unwrap().unwrap();
    (fixture, row)
}

/// The verifier of a head's bind proof.
#[cfg(test)]
const PROOF_SHA256: &str = "630dcd2966c4336691125448bbb25b4ff412a49c732db2c8abc1b8581bd710dd";

/// Leaves `head` with a registration that no daemon has seen yet, and answers its epoch.
#[cfg(test)]
fn stage_registration(fixture: &Fixture, head: &SessionScopeRow, sha256: Option<&str>) -> u64 {
    let store = fixture.store();
    let next = store.session_scope_epoch_floor(&head.scope_ref).unwrap().unwrap() + 1;
    assert!(store.stage_head_scope_registration(head, next, sha256).unwrap());
    next
}

#[cfg(test)]
const HEAD_RUNNER: &str = "thalamus-harness";

#[cfg(test)]
fn runner_registration_fixture(label: &str, harness: &str) -> (Fixture, SessionScopeRow) {
    let fixture = Fixture::new(label);
    fixture.add_head("agent_head", harness, "ses_head");
    let store = fixture.store();
    store.reconcile_session_scopes(5, 60_000).unwrap();
    store.record_runner_head_plan(
        &prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: "agent_head".into(),
            runner_module: HEAD_RUNNER.into(),
            harness: harness.into(),
            native_session: "ses_head".into(),
            project_root: fixture.scratch.path().to_string_lossy().into_owned(),
            model: json!({"provider":"test","model":"test"}),
            plan: json!({"items":[]}),
            plan_identity: "registration-plan".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        },
        6,
    ).unwrap();
    assert!(store
        .mark_runner_head_host_started("agent_head", "registration-plan", 7)
        .unwrap());
    assert!(store
        .mark_runner_head_adopted("agent_head", "registration-plan", 8)
        .unwrap());
    let row = store.session_scope_for_agent("agent_head").unwrap().unwrap();
    (fixture, row)
}

#[tokio::test]
async fn sync_honors_a_historical_live_replacement_flag_after_reopen() {
    for harness in ["opencode", "pi"] {
        for replace_live in [true, false] {
            let (mut fixture, row) = runner_registration_fixture("register-legacy", harness);
            let offered = row.scope_epoch + 1;
            assert!(fixture.store().seed_legacy_head_scope_registration(
                &row, offered, Some(PROOF_SHA256), replace_live,
            ).unwrap());
            fixture.reopen();
            let store = fixture.store();
            assert_eq!(store.session_scope_for_ref(&row.scope_ref).unwrap().unwrap(), row);
            let pending = store.pending_head_scope_registration(&row.scope_ref).unwrap().unwrap();
            assert_eq!(pending.scope_epoch, offered);
            assert_eq!(pending.replace_live, replace_live);
            assert_eq!(pending.bind_proof_sha256.as_deref(), Some(PROOF_SHA256));
            assert_eq!(store.session_scope_epoch_floor(&row.scope_ref).unwrap(), Some(offered));

            let port = Arc::new(HeadRegistrationPort::default());
            let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
            assert!(matches!(owner.sync_once(20).await, SyncOutcome::Sent { refused, .. } if refused.is_empty()));
            let records = port.records.lock().unwrap();
            let [sent] = records.as_slice() else { panic!("expected one head record") };
            assert_eq!(sent.scope_ref, row.scope_ref);
            assert_eq!(sent.scope_epoch, offered);
            assert_eq!(sent.replace_only_if_idle, !replace_live);
            assert_eq!(sent.bind_proof_sha256.as_deref(), Some(PROOF_SHA256));
            assert!(store.pending_head_scope_registration(&row.scope_ref).unwrap().is_none());
            assert_eq!(store.session_scope_for_ref(&row.scope_ref).unwrap().unwrap().scope_epoch, offered);
        }
    }
}

#[tokio::test]
async fn a_lost_registration_reply_is_repaired_from_verifier_only_state_after_restart() {
    let (mut fixture, row) = registration_fixture("register-repair");
    let port = Arc::new(HeadRegistrationPort::default());
    port.lose_reply.store(true, Ordering::Release);
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    owner.sync_once(10).await;
    stage_registration(&fixture, &row, Some(PROOF_SHA256));
    assert!(!matches!(owner.sync_once(15).await, SyncOutcome::Sent { .. }));
    let pending = fixture.store().pending_head_scope_registration(&row.scope_ref).unwrap().unwrap();
    let pending_hash = pending.bind_proof_sha256.unwrap();
    assert_eq!(fixture.store().session_scope_for_ref(&row.scope_ref).unwrap().unwrap().scope_epoch, row.scope_epoch);
    drop(owner);
    fixture.reopen();
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    assert!(matches!(owner.sync_once(20).await, SyncOutcome::Sent { .. }));
    assert_eq!(fixture.store().head_scope_bind_proof_sha256(&row.scope_ref, pending.scope_epoch).unwrap(), Some(pending_hash));
    assert!(fixture.store().pending_head_scope_registration(&row.scope_ref).unwrap().is_none());
}

#[test]
fn core_carrier_selectors_never_custody_a_hosts_bind_proof() {
    let selector = crate::outbound_scope::core_scope_selector("head", 7, &ScopeAttributes::default(), "plexus").unwrap();
    assert!(selector.bind_proof.is_none());
    assert!(!selector.hold_presence);
    assert!(serde_json::to_value(selector).unwrap().get("bind_proof").is_none());
}

#[tokio::test]
async fn head_registration_reapplies_a_live_worker_in_the_same_generation() {
    let (fixture, head) = registration_fixture("register-live-child");
    fixture.launch("bg_live", "ses_head", None);
    let worker = fixture.store().session_scope_for_task("bg_live").unwrap().unwrap();
    let port = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    owner.sync_once(10).await;
    let epoch = stage_registration(&fixture, &head, None);
    owner.sync_once(15).await;
    let syncs = port.syncs.lock().unwrap();
    let (_, records) = syncs.last().unwrap();
    let published_head = records.iter().find(|record| record.scope_ref == head.scope_ref).unwrap();
    let published_worker = records.iter().find(|record| record.scope_ref == worker.scope_ref).unwrap();
    assert_eq!(published_head.scope_epoch, epoch);
    assert_eq!(published_worker.parent.as_ref().unwrap().scope_epoch, epoch);
    assert_eq!(published_worker.scope_epoch, worker.scope_epoch);
    drop(syncs);
    assert_eq!(port.applied.lock().unwrap()[&worker.scope_ref].parent.as_ref().unwrap().scope_epoch, epoch);
    wait_until_synced(owner.synced_view(), &worker.scope_ref, worker.scope_epoch, Duration::from_millis(10)).await.unwrap();
}

#[tokio::test]
async fn pending_head_registration_repairs_its_live_worker_after_a_lost_reply() {
    let (mut fixture, head) = registration_fixture("register-repair-child");
    fixture.launch("bg_live", "ses_head", None);
    let worker = fixture.store().session_scope_for_task("bg_live").unwrap().unwrap();
    let port = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    owner.sync_once(10).await;
    port.lose_reply.store(true, Ordering::Release);
    stage_registration(&fixture, &head, None);
    assert!(!matches!(owner.sync_once(15).await, SyncOutcome::Sent { .. }));
    let pending = fixture.store().pending_head_scope_registration(&head.scope_ref).unwrap().unwrap();
    drop(owner);
    fixture.reopen();
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    assert!(matches!(owner.sync_once(20).await, SyncOutcome::Sent { refused, .. } if refused.is_empty()));
    assert_eq!(port.applied.lock().unwrap()[&worker.scope_ref].parent.as_ref().unwrap().scope_epoch, pending.scope_epoch);
    wait_until_synced(owner.synced_view(), &worker.scope_ref, worker.scope_epoch, Duration::from_millis(10)).await.unwrap();
    assert_eq!(fixture.store().session_scope_for_task("bg_live").unwrap().unwrap().parent.unwrap().scope_epoch, pending.scope_epoch);
}

#[tokio::test]
async fn a_busy_head_registration_keeps_its_live_worker_on_the_held_parent_epoch() {
    let (fixture, head) = registration_fixture("register-busy-child");
    fixture.launch("bg_live", "ses_head", None);
    let worker = fixture.store().session_scope_for_task("bg_live").unwrap().unwrap();
    let port = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    owner.sync_once(10).await;
    port.held.store(true, Ordering::Release);
    stage_registration(&fixture, &head, None);
    assert!(matches!(owner.sync_once(15).await, SyncOutcome::Sent { refused, .. } if refused.iter().any(|(scope, code)| *scope == head.scope_ref && code == crate::scope_bind_proof::EPOCH_IN_USE)));
    assert_eq!(port.applied.lock().unwrap()[&worker.scope_ref].parent.as_ref().unwrap().scope_epoch, head.scope_epoch);
    assert_eq!(fixture.store().session_scope_for_task("bg_live").unwrap().unwrap().parent.unwrap().scope_epoch, head.scope_epoch);
    wait_until_synced(owner.synced_view(), &worker.scope_ref, worker.scope_epoch, Duration::from_millis(10)).await.unwrap();
    wait_until_synced(owner.synced_view(), &head.scope_ref, head.scope_epoch, Duration::from_millis(10)).await.unwrap();
    assert!(matches!(owner.sync_once(20).await, SyncOutcome::Sent { refused, .. } if refused.is_empty()));
}

#[tokio::test]
async fn an_explicitly_ended_running_worker_recovers_above_its_floor_without_changing_identity() {
    let fixture = Fixture::new("recover-ended-worker");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.launch("bg_ended", "ses_head", None);
    fixture.sql("UPDATE manager_task SET task_state='running' WHERE background_task_id='bg_ended'", &[]);
    let port = Arc::new(FakePort::default());
    let lines = Arc::new(Mutex::new(Vec::new()));
    let owner = fixture.owner(&port).with_log(logged(&lines));
    owner.sync_once(1_000).await;
    let before = fixture.store().session_scope_for_task("bg_ended").unwrap().unwrap();
    let mut expected_record = port.calls().last().unwrap().1.iter().find(|record| record.scope_ref == before.scope_ref).unwrap().clone();
    expected_record.scope_epoch = 85;
    fixture.sql("UPDATE session_scope SET epoch_floor=84 WHERE scope_ref=?1", &[&before.scope_ref]);
    port.replies.lock().unwrap().push_back(Ok(AcceptedSync {
        generation: 1_001,
        results: vec![ScopeRecordResult { scope_ref: before.scope_ref.clone(), scope_epoch: before.scope_epoch,
            outcome: ScopeRecordOutcome::Refused, code: Some("scope_epoch_ended".into()), message: None, version: None, parent_state: None }],
        ended: vec![],
    }));
    owner.state.lock().unwrap().last_accepted = None;
    owner.sync_once(1_001).await;
    let mut expected = before.clone();
    expected.scope_epoch = 85;
    assert_eq!(fixture.store().session_scope_for_task("bg_ended").unwrap().unwrap(), expected);
    assert!(matches!(owner.sync_once(1_002).await, SyncOutcome::Sent { refused, .. } if refused.is_empty()));
    wait_until_synced(owner.synced_view(), &before.scope_ref, 85, Duration::from_millis(10)).await.unwrap();
    assert_eq!(port.calls().last().unwrap().1.iter().find(|record| record.scope_ref == before.scope_ref).unwrap(), &expected_record);
    let logs = lines.lock().unwrap();
    let recovered: Vec<_> = logs.iter().filter(|line| line.contains("recovering ended worker")).collect();
    assert_eq!(recovered.len(), 1);
    assert!(recovered[0].contains(&before.scope_ref));
    assert!(recovered[0].contains(&format!("epoch {} -> 85", before.scope_epoch)));
}

/// After a restore is undone, the daemon has ended the scope of a head that only
/// this store knows.
#[tokio::test]
async fn a_head_whose_epoch_the_daemon_ended_is_registered_above_it() {
    let fixture = Fixture::new("ended-head");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    owner.sync_once(1_000).await;
    let sent = port.calls().last().unwrap().1.clone();
    let [head] = &sent[..] else { panic!("expected one head: {sent:?}") };
    port.replies.lock().unwrap().push_back(Ok(AcceptedSync {
        generation: 1_001,
        results: vec![ScopeRecordResult { scope_ref: head.scope_ref.clone(), scope_epoch: head.scope_epoch,
            outcome: ScopeRecordOutcome::Refused, code: Some("scope_epoch_ended".into()), message: None, version: None, parent_state: None }],
        ended: vec![],
    }));
    owner.state.lock().unwrap().last_accepted = None;
    owner.sync_once(1_001).await;
    assert!(matches!(owner.sync_once(1_002).await, SyncOutcome::Sent { refused, .. } if refused.is_empty()));
    let again = port.calls().last().unwrap().1.clone();
    assert_eq!(again[0].scope_ref, head.scope_ref);
    assert!(again[0].scope_epoch > head.scope_epoch);
    wait_until_synced(owner.synced_view(), &head.scope_ref, again[0].scope_epoch, Duration::from_millis(10)).await.unwrap();
}

#[tokio::test]
async fn a_store_behind_the_daemon_raises_the_epochs_of_its_head_and_worker() {
    let fixture = Fixture::new("regressed-scopes");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.launch("bg_behind", "ses_head", None);
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    owner.sync_once(1_000).await;
    let sent = port.calls().last().unwrap().1.clone();
    assert_eq!(sent.iter().map(|record| record.kind).collect::<HashSet<_>>(), HashSet::from([ScopeKind::Head, ScopeKind::Worker]));
    port.replies.lock().unwrap().push_back(Ok(AcceptedSync {
        generation: 1_001,
        results: sent.iter().map(|record| ScopeRecordResult { scope_ref: record.scope_ref.clone(), scope_epoch: record.scope_epoch,
            outcome: ScopeRecordOutcome::Refused, code: Some("scope_epoch_regressed".into()), message: None, version: None, parent_state: None }).collect(),
        ended: vec![],
    }));
    owner.state.lock().unwrap().last_accepted = None;
    owner.sync_once(1_001).await;
    assert!(matches!(owner.sync_once(1_002).await, SyncOutcome::Sent { refused, .. } if refused.is_empty()));
    let again = port.calls().last().unwrap().1.clone();
    assert_eq!(again.len(), sent.len());
    for record in &again {
        let before = sent.iter().find(|before| before.scope_ref == record.scope_ref).unwrap();
        assert_eq!(record.scope_epoch, before.scope_epoch + 1_000);
        wait_until_synced(owner.synced_view(), &record.scope_ref, record.scope_epoch, Duration::from_millis(10)).await.unwrap();
    }
}

#[tokio::test]
async fn busy_and_parent_refusals_never_advance_a_running_worker_epoch() {
    for code in ["scope_epoch_in_use", "scope_parent_not_permitted"] {
        let fixture = Fixture::new("non-ended-worker");
        fixture.launch("bg_live", "ses_parent", None);
        fixture.sql("UPDATE manager_task SET task_state='running' WHERE background_task_id='bg_live'", &[]);
        let port = Arc::new(FakePort::default());
        let owner = fixture.owner(&port);
        owner.sync_once(1_000).await;
        let before = fixture.store().session_scope_for_task("bg_live").unwrap().unwrap();
        assert_eq!(fixture.store().session_scope_epoch_floor(&before.scope_ref).unwrap(), Some(before.scope_epoch));
        port.replies.lock().unwrap().push_back(Ok(AcceptedSync {
            generation: 1_001,
            results: vec![ScopeRecordResult { scope_ref: before.scope_ref.clone(), scope_epoch: before.scope_epoch,
                outcome: ScopeRecordOutcome::Refused, code: Some(code.into()), message: None, version: None, parent_state: None }],
            ended: vec![],
        }));
        owner.state.lock().unwrap().last_accepted = None;
        owner.sync_once(1_001).await;
        assert_eq!(fixture.store().session_scope_for_task("bg_live").unwrap().unwrap(), before);
        assert_eq!(fixture.store().session_scope_epoch_floor(&before.scope_ref).unwrap(), Some(before.scope_epoch));
    }
}
