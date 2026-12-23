#[derive(Default)]
struct HeadRegistrationPort {
    held: std::sync::atomic::AtomicBool,
    lose_reply: std::sync::atomic::AtomicBool,
    refuse_rotation: std::sync::atomic::AtomicBool,
    hold_describe: std::sync::atomic::AtomicBool,
    describe_calls: AtomicU64,
    release_describe: tokio::sync::Notify,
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
    let refusal = owner.register_test_head_scope(head.scope_ref.clone(), head.scope_epoch, None).await.unwrap_err();
    assert_eq!(refusal.code, crate::scope_bind_proof::UNAVAILABLE);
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

#[tokio::test]
async fn live_upgrade_refuses_head_registration_during_the_cut() {
    let (fixture, head) = registration_fixture("register-reconnect");
    let port = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    assert!(matches!(owner.sync_once(10).await, SyncOutcome::Sent { .. }));
    let before = owner.resume_scope_records().unwrap();
    let floor = fixture.store().session_scope_epoch_floor(&head.scope_ref).unwrap();
    port.hold_describe.store(true, Ordering::Release);
    let mut registration = Box::pin(owner.register_test_head_scope(head.scope_ref.clone(), head.scope_epoch, None));
    assert!(futures_util::poll!(&mut registration).is_pending());
    assert_eq!(port.describe_calls.load(Ordering::Acquire), 1);

    owner.begin_scope_reconnect(1);
    port.release_describe.notify_one();
    assert_eq!(registration.await.unwrap_err().code, crate::scope_bind_proof::UNAVAILABLE);
    let refused_during_hook = owner.register_test_head_scope(head.scope_ref.clone(), head.scope_epoch, None).await;
    assert_eq!(refused_during_hook.unwrap_err().code, crate::scope_bind_proof::UNAVAILABLE);
    assert_eq!(port.describe_calls.load(Ordering::Acquire), 1);
    assert_eq!(port.syncs.lock().unwrap().len(), 1);
    assert_eq!(fixture.store().session_scope_epoch_floor(&head.scope_ref).unwrap(), floor);
    assert!(fixture.store().pending_head_scope_registration(&head.scope_ref).unwrap().is_none());
    assert_eq!(owner.resume_scope_records().unwrap(), before);
}

#[async_trait]
impl ScopeSyncPort for Arc<HeadRegistrationPort> {
    async fn scope_epoch(&self, _: Principal, _: String) -> Result<Option<u64>, ScopeCallError> {
        self.describe_calls.fetch_add(1, Ordering::AcqRel);
        if self.hold_describe.swap(false, Ordering::AcqRel) {
            self.release_describe.notified().await;
        }
        Ok(Some(self.epoch.load(Ordering::Acquire)))
    }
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

#[cfg(test)]
fn admit_runner_registration(
    fixture: &Fixture,
    harness: &str,
    mut request: Value,
) -> crate::host_scope::ValidatedRegistration {
    request["harness"] = json!(harness);
    request["session"] = json!("ses_head");
    crate::host_scope::validate_register(
        fixture.store(),
        request,
        Some((harness, "ses_head", Some(&reserved(HEAD_RUNNER)))),
    ).unwrap()
}

#[tokio::test]
async fn first_head_registration_returns_a_reply_only_proof_and_persists_only_its_hash() {
    use base64::Engine;
    use sha2::Digest;
    let (fixture, row) = runner_registration_fixture("register-first", "opencode");
    let port = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    let registration = admit_runner_registration(&fixture, "opencode", json!({"bind_proof":"v1"}));
    let reply = owner.register_head_scope(registration).await.unwrap();
    let wire = serde_json::to_value(&reply).unwrap();
    let proof = wire["bind_proof"].as_str().unwrap();
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(proof).unwrap();
    assert_eq!(bytes.len(), 32);
    let expected = format!("{:x}", sha2::Sha256::digest(&bytes));
    assert_eq!(reply.scope.scope_epoch, row.scope_epoch + 1);
    assert_eq!(fixture.store().head_scope_bind_proof_sha256(&row.scope_ref, reply.scope.scope_epoch).unwrap(), Some(expected));
    assert!(!format!("{reply:?}").contains(proof));
    assert!(!serde_json::to_string(&*port.records.lock().unwrap()).unwrap().contains(proof));
    assert!(fixture.store().pending_head_scope_registration(&row.scope_ref).unwrap().is_none());
}

#[tokio::test]
async fn a_held_head_epoch_refuses_rotation_without_issuing_a_proof_or_changing_the_hash() {
    for harness in ["opencode", "pi"] {
        let (fixture, row) = runner_registration_fixture("register-held", harness);
        let store = fixture.store();
        let port = Arc::new(HeadRegistrationPort::default());
        let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
        let admit = |request| admit_runner_registration(&fixture, harness, request);
        let reply = owner
            .register_head_scope(admit(json!({"bind_proof":"v1"})))
            .await
            .unwrap();
        let proof = serde_json::to_value(reply).unwrap()["bind_proof"].clone();
        assert!(proof.is_string());
        let before = store.session_scope_for_ref(&row.scope_ref).unwrap().unwrap();
        let hash = store.head_scope_bind_proof_sha256(&row.scope_ref, before.scope_epoch).unwrap();
        assert!(hash.is_some());
        let offered = store.session_scope_epoch_floor(&row.scope_ref).unwrap().unwrap() + 1;

        port.held.store(true, Ordering::Release);
        let request = json!({"bind_proof":"v1", "previous_bind_proof":proof});
        let refusal = owner.register_head_scope(admit(request.clone())).await.unwrap_err();
        assert_eq!(refusal.code, crate::scope_bind_proof::EPOCH_IN_USE);
        assert!(refusal.detail.is_none());
        assert_eq!(store.session_scope_for_ref(&row.scope_ref).unwrap().unwrap(), before);
        assert_eq!(store.head_scope_bind_proof_sha256(&row.scope_ref, before.scope_epoch).unwrap(), hash);
        assert_eq!(*port.hash.lock().unwrap(), hash);
        assert!(store.pending_head_scope_registration(&row.scope_ref).unwrap().is_none());
        assert_eq!(store.session_scope_epoch_floor(&row.scope_ref).unwrap(), Some(offered));

        port.held.store(false, Ordering::Release);
        let rotated = owner.register_head_scope(admit(request)).await.unwrap();
        assert_eq!(rotated.scope.scope_epoch, offered + 1);
        assert_ne!(serde_json::to_value(rotated).unwrap()["bind_proof"], proof);
        let records = port.records.lock().unwrap();
        assert_eq!(records.iter().filter(|r| r.scope_epoch == offered).count(), 1);
        assert!(records.iter().all(|record| {
            record.kind == ScopeKind::Head
                && record.replace_only_if_idle
                && !record.carriers.iter().any(|carrier| {
                    carrier.principal == Principal::Direct && carrier.targets.is_none()
                })
        }), "{harness} head records must be idle-only and carry no bare Direct grant");
    }
}

#[tokio::test]
async fn head_registration_requires_v2_and_idle_capabilities_before_setting_a_hash() {
    use crate::scope_bind_proof::{CAP_SCOPE_BIND_PROOF_V1, CAP_SCOPE_BIND_PROOF_V2, CAP_SCOPE_REPLACE_IF_IDLE_V1};
    for (capabilities, apply, host, available, protected) in [
        (vec![], true, Some("v1"), false, false),
        (vec![CAP_SCOPE_BIND_PROOF_V2.into()], true, Some("v1"), false, false),
        (all_registration_capabilities(), false, Some("v1"), false, false),
        (vec![CAP_SCOPE_BIND_PROOF_V1.into(), CAP_SCOPE_REPLACE_IF_IDLE_V1.into()], true, Some("v1"), true, false),
        (all_registration_capabilities(), true, None, true, false),
        (all_registration_capabilities(), true, Some("v1"), true, true),
    ] {
        let (fixture, row) = runner_registration_fixture("register-gates", "opencode");
        let port = Arc::new(HeadRegistrationPort::default());
        let owner = registration_owner(&fixture, &port, &capabilities).with_scope_apply_supported(apply);
        let mut request = json!({"bind_proof":host});
        if host.is_none() {
            request["previous_bind_proof"] = serde_json::to_value(
                crate::scope_bind_proof::BindProofMaterial::mint().unwrap().proof,
            ).unwrap();
        }
        let registration = admit_runner_registration(&fixture, "opencode", request);
        let result = owner.register_head_scope(registration).await;
        assert_eq!(result.is_ok(), available);
        if available {
            let reply = result.unwrap();
            assert_eq!(reply.bind_proof.is_some(), protected);
            let sent = port.records.lock().unwrap();
            assert!(sent.len() >= 2);
            assert!(sent.iter().all(|r| r.replace_only_if_idle));
            assert_eq!(sent.last().unwrap().bind_proof_sha256.is_some(), protected);
            assert_eq!(fixture.store()
                .head_scope_bind_proof_sha256(&row.scope_ref, reply.scope.scope_epoch)
                .unwrap()
                .is_some(), protected);
        } else {
            assert_eq!(result.unwrap_err().code, crate::scope_bind_proof::UNAVAILABLE);
            assert!(port.records.lock().unwrap().is_empty());
            assert_eq!(fixture.store().session_scope_for_ref(&row.scope_ref).unwrap().unwrap(), row);
        }
    }
}

#[tokio::test]
async fn runner_registration_rechecks_the_binding_at_staging() {
    let (fixture, row) = runner_registration_fixture("register-rebound", "opencode");
    let store = fixture.store();
    let port = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    assert!(matches!(owner.sync_once(10).await, SyncOutcome::Sent { .. }));
    let sent = port.records.lock().unwrap().len();
    let floor = store.session_scope_epoch_floor(&row.scope_ref).unwrap().unwrap();
    let registration = admit_runner_registration(&fixture, "opencode", json!({"bind_proof":"v1"}));

    let mut binding = store.runner_head_binding("agent_head").unwrap().unwrap();
    binding.runner_module = "different-runner".into();
    store.record_runner_head_plan(&binding, 11).unwrap();
    assert_eq!(store.runner_head_binding("agent_head").unwrap().unwrap().runner_module, "different-runner");
    assert_eq!(owner.register_head_scope(registration).await.unwrap_err().code, crate::scope_bind_proof::UNAVAILABLE);
    assert!(store.pending_head_scope_registration(&row.scope_ref).unwrap().is_none());
    assert_eq!(store.session_scope_epoch_floor(&row.scope_ref).unwrap(), Some(floor));
    assert_eq!(store.session_scope_for_ref(&row.scope_ref).unwrap().unwrap(), row);
    assert_eq!(port.records.lock().unwrap().len(), sent);

    assert!(store.stage_head_scope_registration(&row, floor + 1, None).unwrap());
    let pending = store.pending_head_scope_registration(&row.scope_ref).unwrap().unwrap();
    assert_eq!(pending.scope_epoch, floor + 1);
    assert!(!pending.replace_live);
    assert_eq!(store.session_scope_epoch_floor(&row.scope_ref).unwrap(), Some(floor + 1));
}

#[tokio::test]
async fn sync_honors_a_historical_live_replacement_flag_after_reopen() {
    for harness in ["opencode", "pi"] {
        for replace_live in [true, false] {
            let (mut fixture, row) = runner_registration_fixture("register-legacy", harness);
            let offered = row.scope_epoch + 1;
            let material = crate::scope_bind_proof::BindProofMaterial::mint().unwrap();
            assert!(fixture.store().seed_legacy_head_scope_registration(
                &row, offered, Some(&material.sha256), replace_live,
            ).unwrap());
            fixture.reopen();
            let store = fixture.store();
            assert_eq!(store.session_scope_for_ref(&row.scope_ref).unwrap().unwrap(), row);
            let pending = store.pending_head_scope_registration(&row.scope_ref).unwrap().unwrap();
            assert_eq!(pending.scope_epoch, offered);
            assert_eq!(pending.replace_live, replace_live);
            assert_eq!(pending.bind_proof_sha256.as_deref(), Some(material.sha256.as_str()));
            assert_eq!(store.session_scope_epoch_floor(&row.scope_ref).unwrap(), Some(offered));

            let port = Arc::new(HeadRegistrationPort::default());
            let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
            assert!(matches!(owner.sync_once(20).await, SyncOutcome::Sent { refused, .. } if refused.is_empty()));
            let records = port.records.lock().unwrap();
            let [sent] = records.as_slice() else { panic!("expected one head record") };
            assert_eq!(sent.scope_ref, row.scope_ref);
            assert_eq!(sent.scope_epoch, offered);
            assert_eq!(sent.replace_only_if_idle, !replace_live);
            assert_eq!(sent.bind_proof_sha256, Some(material.sha256));
            assert!(store.pending_head_scope_registration(&row.scope_ref).unwrap().is_none());
            assert_eq!(store.session_scope_for_ref(&row.scope_ref).unwrap().unwrap().scope_epoch, offered);
        }
    }
}

#[tokio::test]
async fn v2_without_idle_refuses_registration_and_never_authorizes_a_hash_or_proof() {
    use crate::scope_bind_proof::{self, BindProofSupport, Capabilities, CAP_SCOPE_BIND_PROOF_V2};
    let advertised = vec![CAP_SCOPE_BIND_PROOF_V2.to_owned()];
    let capabilities = Capabilities::from_advertised(&advertised);
    let host = Some(BindProofSupport::V1);
    assert!(capabilities.bind_proof);
    assert!(!capabilities.replace_if_idle);

    let (fixture, before) = registration_fixture("register-v2-without-idle");
    let port = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &port, &advertised);

    // Check admission independently: v2 alone must not cause a publication or
    // durable registration, even when the host declares proof support.
    let refusal = owner.register_test_head_scope(before.scope_ref.clone(), before.scope_epoch, host).await.unwrap_err();
    assert_eq!(refusal.code, scope_bind_proof::UNAVAILABLE);
    assert!(refusal.detail.is_none());
    assert!(serde_json::to_value(&refusal).unwrap().get("bind_proof").is_none());
    assert!(port.records.lock().unwrap().is_empty());
    assert_eq!(fixture.store().session_scope_for_ref(&before.scope_ref).unwrap().unwrap(), before);
    assert_eq!(fixture.store().head_scope_bind_proof_sha256(&before.scope_ref, before.scope_epoch).unwrap(), None);
    assert!(fixture.store().pending_head_scope_registration(&before.scope_ref).unwrap().is_none());

    // register_head_scope refuses before calling protects when idle replacement
    // is unavailable. Assert protects separately so it must also reject v2 alone.
    assert!(!capabilities.protects(host));
}

#[tokio::test]
async fn a_lost_registration_reply_is_repaired_from_verifier_only_state_after_restart() {
    let (mut fixture, row) = registration_fixture("register-repair");
    let port = Arc::new(HeadRegistrationPort::default());
    port.lose_reply.store(true, Ordering::Release);
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    let refusal = owner.register_test_head_scope(row.scope_ref.clone(), row.scope_epoch, Some(crate::scope_bind_proof::BindProofSupport::V1)).await.unwrap_err();
    assert_eq!(refusal.code, crate::scope_bind_proof::UNAVAILABLE);
    let pending = fixture.store().pending_head_scope_registration(&row.scope_ref).unwrap().unwrap();
    let pending_hash = pending.bind_proof_sha256.unwrap();
    assert_eq!(fixture.store().session_scope_for_ref(&row.scope_ref).unwrap().unwrap().scope_epoch, row.scope_epoch);
    drop(owner);
    fixture.reopen();
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    assert!(matches!(owner.sync_once(20).await, SyncOutcome::Sent { .. }));
    assert_eq!(fixture.store().head_scope_bind_proof_sha256(&row.scope_ref, pending.scope_epoch).unwrap(), Some(pending_hash));
    assert!(fixture.store().pending_head_scope_registration(&row.scope_ref).unwrap().is_none());
    let fresh = owner.register_test_head_scope(row.scope_ref.clone(), pending.scope_epoch, Some(crate::scope_bind_proof::BindProofSupport::V1)).await.unwrap();
    assert!(fresh.scope.scope_epoch > pending.scope_epoch);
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
    let reply = owner.register_test_head_scope(head.scope_ref.clone(), head.scope_epoch, None).await.unwrap();
    let syncs = port.syncs.lock().unwrap();
    let (_, records) = syncs.last().unwrap();
    let published_head = records.iter().find(|record| record.scope_ref == head.scope_ref).unwrap();
    let published_worker = records.iter().find(|record| record.scope_ref == worker.scope_ref).unwrap();
    assert_eq!(published_head.scope_epoch, reply.scope.scope_epoch);
    assert_eq!(published_worker.parent.as_ref().unwrap().scope_epoch, reply.scope.scope_epoch);
    assert_eq!(published_worker.scope_epoch, worker.scope_epoch);
    drop(syncs);
    assert_eq!(port.applied.lock().unwrap()[&worker.scope_ref].parent.as_ref().unwrap().scope_epoch, reply.scope.scope_epoch);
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
    assert!(owner.register_test_head_scope(head.scope_ref.clone(), head.scope_epoch, None).await.is_err());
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
async fn head_reregistration_advances_past_the_daemons_current_epoch() {
    let (fixture, head) = registration_fixture("register-daemon-floor");
    let port = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    owner.sync_once(10).await;
    port.epoch.store(84, Ordering::Release);
    let reply = owner.register_test_head_scope(head.scope_ref.clone(), head.scope_epoch, None).await.unwrap();
    assert_eq!(reply.scope.scope_epoch, 85);
    assert_eq!(port.syncs.lock().unwrap().last().unwrap().1.iter().find(|record| record.scope_ref == head.scope_ref).unwrap().scope_epoch, 85);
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
    let refusal = owner.register_test_head_scope(head.scope_ref.clone(), head.scope_epoch, None).await.unwrap_err();
    assert_eq!(refusal.code, crate::scope_bind_proof::EPOCH_IN_USE);
    assert_eq!(port.applied.lock().unwrap()[&worker.scope_ref].parent.as_ref().unwrap().scope_epoch, head.scope_epoch);
    assert_eq!(fixture.store().session_scope_for_task("bg_live").unwrap().unwrap().parent.unwrap().scope_epoch, head.scope_epoch);
    wait_until_synced(owner.synced_view(), &worker.scope_ref, worker.scope_epoch, Duration::from_millis(10)).await.unwrap();
    wait_until_synced(owner.synced_view(), &head.scope_ref, head.scope_epoch, Duration::from_millis(10)).await.unwrap();
    assert!(matches!(owner.sync_once(20).await, SyncOutcome::Sent { refused, .. } if refused.is_empty()));
}

#[tokio::test]
async fn head_registration_epoch_floor_survives_core_and_daemon_restarts() {
    let (mut fixture, head) = registration_fixture("register-persisted-floor");
    let port = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &port, &all_registration_capabilities());
    owner.sync_once(10).await;
    port.epoch.store(83, Ordering::Release);
    port.held.store(true, Ordering::Release);
    assert_eq!(owner.register_test_head_scope(head.scope_ref.clone(), head.scope_epoch, None).await.unwrap_err().code, crate::scope_bind_proof::EPOCH_IN_USE);
    assert_eq!(fixture.store().session_scope_epoch_floor(&head.scope_ref).unwrap(), Some(84));
    assert!(fixture.store().pending_head_scope_registration(&head.scope_ref).unwrap().is_none());
    drop(owner);
    fixture.reopen();
    let restarted = Arc::new(HeadRegistrationPort::default());
    let owner = registration_owner(&fixture, &restarted, &all_registration_capabilities());
    let reply = owner.register_test_head_scope(head.scope_ref, head.scope_epoch, None).await.unwrap();
    assert_eq!(reply.scope.scope_epoch, 85, "a daemon restart must not erase core's offered epoch floor");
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
