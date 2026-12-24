use super::*;

struct NoWithdraw;

#[async_trait]
impl crate::relay_custody::RelayWithdrawPort for NoWithdraw {
    async fn withdraw(
        &self,
        _: &prefrontal_core_store::relay_record::RelayRecord,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        Ok(json!({"answer":"unknown_call"}))
    }
}

fn derivations(owner: &ScopeOwner<impl ScopeSyncPort>) -> usize {
    owner.state.lock().unwrap().derivations
}

#[tokio::test(start_paused = true)]
async fn held_worker_send_wait_stores_no_poke() {
    let fixture = Fixture::new("held-worker-send");
    fixture.launch("bg_worker", "ses_parent", None);
    let owner = fixture.owner(&Arc::new(FakePort::default()));
    owner.sync_once(1_000).await;
    let row = fixture
        .store()
        .session_scope_for_task("bg_worker")
        .unwrap()
        .unwrap();
    let pokes = ScopePokes::default();
    wait_until_held(
        owner.synced_view(),
        &row.scope_ref,
        row.scope_epoch,
        Duration::ZERO,
        || pokes.poke(Location::caller()),
    )
    .await
    .expect("a held worker scope is ready for sends immediately");
    assert!(
        tokio::time::timeout(Duration::ZERO, pokes.changes.notified())
            .await
            .is_err()
    );
    assert!(pokes.counts().is_empty());
}

#[tokio::test(start_paused = true)]
async fn poke_burst_derives_once_and_keeps_the_timer_pass() {
    let fixture = Fixture::new("scope-poke-burst");
    fixture.launch("bg_worker", "ses_parent", None);
    let owner = fixture
        .owner(&Arc::new(FakePort::default()))
        .with_withdraw_port(Arc::new(NoWithdraw));
    let pokes = ScopePokes::default();
    let (closed, closing) = tokio::sync::oneshot::channel();
    let loop_task = run_sync_loop(&owner, &pokes.changes, async {
        let _ = closing.await;
    });
    let burst = async {
        settle().await;
        let view = owner.synced_view();
        assert_eq!(view.borrow().passes, 1);
        let before = derivations(&owner);
        let source = Location::caller();
        for _ in 0..4 {
            pokes.poke(source);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(view.borrow().passes, 1, "no pass inside the floor");
        }
        tokio::time::sleep(Duration::from_millis(110)).await;
        assert_eq!(view.borrow().passes, 2);
        assert_eq!(derivations(&owner) - before, 1);
        assert_eq!(
            pokes.counts(),
            std::collections::BTreeMap::from([(format!("{}:{}", source.file(), source.line()), 4)])
        );
        // The coalesced burst left no trailing permit, and the periodic pass
        // still runs with no more pokes.
        tokio::time::sleep(SYNC_INTERVAL - Duration::from_millis(100)).await;
        assert_eq!(view.borrow().passes, 2);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(view.borrow().passes, 3);
        closed.send(()).unwrap();
    };
    tokio::join!(loop_task, burst);
}

#[tokio::test(start_paused = true)]
async fn missing_worker_scope_wait_pokes_and_gets_it_published() {
    let fixture = Fixture::new("scope-poke-publish");
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    let pokes = ScopePokes::default();
    let (closed, closing) = tokio::sync::oneshot::channel();
    let loop_task = run_sync_loop(&owner, &pokes.changes, async {
        let _ = closing.await;
    });
    let waiter = async {
        settle().await;
        let view = owner.synced_view();
        assert_eq!(view.borrow().passes, 1);
        fixture.launch("bg_new", "ses_parent", None);
        let row = fixture
            .store()
            .session_scope_for_task("bg_new")
            .unwrap()
            .unwrap();
        assert!(!view.borrow().scopes.contains_key(&row.scope_ref));
        wait_until_held(
            view.clone(),
            &row.scope_ref,
            row.scope_epoch,
            POKE_PASS_INTERVAL * 2,
            || pokes.poke(Location::caller()),
        )
        .await
        .expect("the wait must publish the missing scope before the timer");
        assert_eq!(
            view.borrow().scopes.get(&row.scope_ref),
            Some(&row.scope_epoch)
        );
        assert_eq!(view.borrow().passes, 2);
        closed.send(()).unwrap();
    };
    tokio::join!(loop_task, waiter);
}

#[tokio::test]
async fn accepting_heads_without_pending_registration_does_not_enter_writer() {
    let fixture = Fixture::new("head-acceptance-writer-cost");
    fixture.add_head("first", "opencode", "first-session");
    fixture.add_head("second", "opencode", "second-session");
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    let (generation, set) = port.calls()[0].clone();
    let heads: Vec<_> = set
        .iter()
        .filter(|record| record.kind == ScopeKind::Head)
        .collect();
    assert_eq!(heads.len(), 2);
    for head in heads {
        assert!(fixture
            .store()
            .pending_head_scope_registration(&head.scope_ref)
            .unwrap()
            .is_none());
    }
    // Measure acceptance alone: generation allocation and initial reconciliation
    // legitimately write before the full snapshot is sent.
    let writers = fixture.store().writer_access_call_count();
    assert!(matches!(
        owner.accepted(generation, set.clone(), accept_all(generation, &set)),
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(fixture.store().writer_access_call_count() - writers, 0);
}

#[tokio::test]
async fn unchanged_pass_derives_once_without_entering_writer() {
    let fixture = Fixture::new("unchanged-pass-cost");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = Arc::new(FakePort::default());
    let mut owner = fixture
        .owner(&port)
        .with_withdraw_port(Arc::new(NoWithdraw));
    owner.scope_workdir_supported = true;
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    let before = derivations(&owner);
    let writers = fixture.store().writer_access_call_count();
    assert_eq!(owner.sync_once(2_000).await, SyncOutcome::Unchanged);
    assert_eq!(derivations(&owner) - before, 1);
    assert_eq!(fixture.store().writer_access_call_count() - writers, 0);
}

#[test]
fn residence_update_bumps_the_scope_input_revision() {
    let fixture = Fixture::new("residence-revision");
    fixture.add_head("agent_00000001", "opencode", "ses_head");
    let before = fixture.store().scope_input_revision().unwrap();
    fixture.sql(
        "UPDATE agent_residence SET residence_address_json='{}' WHERE agent_id='agent_00000001'",
        &[],
    );
    assert!(fixture.store().scope_input_revision().unwrap() > before);
}

#[test]
fn authorization_inputs_have_insert_update_delete_revision_triggers() {
    let fixture = Fixture::new("revision-boundaries");
    let conn = rusqlite::Connection::open(fixture.path()).unwrap();
    for table in [
        "session_scope",
        "head_scope_registration",
        "session_scope_dirty_task",
        "manager_task",
        "sidekick_session_binding",
        "llm_attempt",
        "flow_package",
        "flow_instance",
        "flow_instance_admitted_version",
        "flow_template_instance",
        "flow_scope",
        "codemode_run_scope",
        "agent_identity_replica_agent",
        "agent_residence",
        "agent_identity_cutover",
    ] {
        for event in ["INSERT", "UPDATE", "DELETE"] {
            let sql: String = conn
                .query_row(
                    "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name=?1",
                    [format!("scope_input_{table}_{event}")],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(sql.contains("revision=revision+1"), "{table} {event}");
        }
    }
    let retired: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='trigger'
             AND name GLOB 'scope_input_spec_v2_*'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(retired, 0);
}

struct MutatingPort {
    port: Arc<FakePort>,
    mutate: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[async_trait]
impl ScopeSyncPort for Arc<MutatingPort> {
    async fn scope_metadata(
        &self,
        _: Principal,
        _: String,
    ) -> Result<Option<subc_protocol::scope::ScopeStamp>, ScopeCallError> {
        if let Some(mutate) = self.mutate.lock().unwrap().take() {
            mutate();
        }
        Ok(None)
    }

    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        self.port.scope_sync(generation, scopes).await
    }
}

#[tokio::test]
async fn changed_inputs_during_location_lookup_rederive_before_publication() {
    for (kind, sql) in [
        (
            "session",
            "UPDATE session_scope SET scope_epoch=scope_epoch+1 WHERE agent_id='agent_head'",
        ),
        (
            "residence",
            "UPDATE agent SET residence_address_json='{}' WHERE agent_id='agent_head'",
        ),
        (
            "run",
            "UPDATE codemode_run_scope SET lifecycle='terminal' WHERE run_id='run'",
        ),
    ] {
        let fixture = Fixture::new(kind);
        fixture.add_head("agent_head", "opencode", "ses_head");
        insert_run(&fixture, "run", 20_000);
        fixture.sql("UPDATE codemode_run_scope SET lifecycle='running'", &[]);
        let port = Arc::new(FakePort::default());
        let path = fixture.path();
        let mutating = Arc::new(MutatingPort {
            port: port.clone(),
            mutate: Mutex::new(None),
        });
        let mut owner = ScopeOwner::new(fixture.store().clone(), mutating.clone(), CORE)
            .with_flow_catalog_port(port.clone())
            .with_scope_apply_supported(true);
        owner.clock = Arc::new(|now| now);
        owner.scope_workdir_supported = true;
        assert!(
            matches!(owner.sync_once(1_000).await, SyncOutcome::Sent { .. }),
            "{kind}"
        );
        *mutating.mutate.lock().unwrap() = Some(Box::new(move || {
            rusqlite::Connection::open(path)
                .unwrap()
                .execute(sql, [])
                .unwrap();
        }));
        let before = derivations(&owner);
        assert!(
            matches!(owner.sync_once(1_001).await, SyncOutcome::Sent { .. }),
            "{kind}"
        );
        assert!(
            derivations(&owner) - before >= 2,
            "{kind} must invalidate the snapshot"
        );
        assert_eq!(
            port.calls().last().unwrap().1,
            owner.read_set(1_001).unwrap(),
            "{kind}"
        );
    }
}

#[tokio::test]
async fn expiry_during_location_lookup_rederives_without_a_revision_change() {
    use std::sync::atomic::AtomicI64;
    for idle_worker in [false, true] {
        let fixture = Fixture::new("lookup-expiry");
        fixture.add_head("agent_head", "opencode", "ses_head");
        fixture.launch("worker", "ses_head", Some("opencode"));
        fixture.terminalize("worker", "completed");
        insert_run(&fixture, "run", 5_000);
        fixture.sql("UPDATE codemode_run_scope SET lifecycle='running'", &[]);
        let clock = Arc::new(AtomicI64::new(1_000));
        let after = if idle_worker { WINDOW + 30 } else { 5_000 };
        let port = Arc::new(FakePort::default());
        let mutating = Arc::new(MutatingPort {
            port: port.clone(),
            mutate: Mutex::new(None),
        });
        let mut owner = ScopeOwner::new(fixture.store().clone(), mutating.clone(), CORE)
            .with_scope_apply_supported(true)
            .with_clock({
                let clock = clock.clone();
                move || clock.load(Ordering::SeqCst)
            });
        owner.scope_workdir_supported = true;
        assert!(matches!(
            owner.sync_once(1_000).await,
            SyncOutcome::Sent { .. }
        ));
        *mutating.mutate.lock().unwrap() = Some(Box::new(move || {
            clock.store(after, Ordering::SeqCst);
        }));
        let before = derivations(&owner);
        let revision = fixture.store().scope_input_revision().unwrap();
        assert!(matches!(
            owner.sync_once(1_000).await,
            SyncOutcome::Sent { .. }
        ));
        assert!(derivations(&owner) - before >= 2);
        if !idle_worker {
            assert_eq!(fixture.store().scope_input_revision().unwrap(), revision);
        }
        let sent = port.calls().last().unwrap().1.clone();
        assert!(!sent.iter().any(|record| record.attributes.run_id.is_some()));
        assert_eq!(
            sent.iter().any(|record| record.kind == ScopeKind::Worker),
            !idle_worker
        );
    }
}

/// Run explicitly against a disposable clone; ordinary test runs never need a
/// live-store fixture. The clock stays fixed so every measured pass is unchanged.
// The benchmark needs user + kernel process CPU time, not elapsed time.
#[cfg(unix)]
#[tokio::test]
#[ignore = "requires SCOPE_BENCH_STORE pointing to a disposable store clone"]
async fn store_copy_sync_pass_cpu_benchmark() {
    let path = std::env::var("SCOPE_BENCH_STORE").expect("disposable clone required");
    let passes = 100;
    let store =
        Arc::new(AlfonsoCoreStore::open_cut_release(&dev_descriptor("scope-bench", path)).unwrap());
    let port = Arc::new(FakePort::default());
    let mut owner = ScopeOwner::new(store.clone(), port.clone(), CORE)
        .with_flow_catalog_port(port)
        .with_withdraw_port(Arc::new(NoWithdraw))
        .with_scope_apply_supported(true)
        .with_worker_runs_supported(true);
    owner.scope_workdir_supported = true;
    let now = now_ms();
    owner.clock = Arc::new(move |_| now);
    for _ in 0..3 {
        assert!(matches!(
            owner.sync_once(now).await,
            SyncOutcome::Sent { .. } | SyncOutcome::Unchanged
        ));
    }
    fn cpu_seconds() -> f64 {
        prefrontal_process::self_cpu_time().unwrap().as_secs_f64()
    }
    let derives = derivations(&owner);
    let writers = store.writer_access_call_count();
    let started = cpu_seconds();
    for _ in 0..passes {
        assert_eq!(owner.sync_once(now).await, SyncOutcome::Unchanged);
    }
    let cpu = cpu_seconds() - started;
    println!("scope-sync benchmark: passes={passes} cpu_seconds={cpu:.9} cpu_ms_per_pass={:.6} derivations_per_pass={} writer_entries_per_pass={}",
        cpu * 1000.0 / passes as f64, (derivations(&owner) - derives) / passes,
        (store.writer_access_call_count() - writers) / passes);
}

#[test]
fn worker_scope_set_does_not_load_full_tasks() {
    let fixture = Fixture::new("narrow-worker-substrates");
    fixture.add_head("parent", "opencode", "ses_parent");
    for (id, substrate) in [
        ("thalamus", Some("thalamus-opencode")),
        ("broca", Some("broca")),
        ("legacy", None),
    ] {
        fixture.launch(id, "ses_parent", substrate);
    }
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    let expected = owner.read_set(100).unwrap();
    // A BLOB in an unrelated payload column makes full task decoding fail,
    // while the substrate and every input to scope derivation remain intact.
    fixture.sql("UPDATE manager_task SET prompt=x'00'", &[]);
    assert!(fixture.store().get_task("thalamus").is_err());
    assert_eq!(owner.read_set(100).unwrap(), expected);
    let row = fixture
        .store()
        .session_scope_for_task("thalamus")
        .unwrap()
        .unwrap();
    assert_eq!(
        worker_runner_module(fixture.store(), &row)
            .unwrap()
            .as_deref(),
        Some("thalamus-harness")
    );
    // Substrates still belong to the captured rows if a scope is removed
    // between listing those rows and reading their runner fields.
    fixture.sql(
        "UPDATE session_scope SET removed_at=101 WHERE task_id='legacy'",
        &[],
    );
    let substrates = fixture
        .store()
        .task_substrates(&["thalamus", "broca", "legacy", "missing"])
        .unwrap();
    assert_eq!(substrates.len(), 3);
    assert_eq!(substrates["legacy"], None);
    assert_eq!(fixture.store().task_substrate("missing").unwrap(), None);
}

#[tokio::test]
async fn full_sync_ignores_legacy_flow_scope_rows_on_initial_and_replacement_connections() {
    let fixture = Fixture::new("unchanged-flow-targets");
    fixture.add_head("head", "opencode", "ses_head");
    for package in ["first", "second"] {
        let manifest = json!({"id": package, "version": 1, "ops": []}).to_string();
        let hash = prefrontal_core_store::flow_install::code_hash("", &manifest);
        fixture
            .store()
            .register_flow_package(package, 1, &hash, &manifest, 1)
            .unwrap();
        fixture
            .store()
            .set_flow_package_approval(
                package,
                1,
                prefrontal_core_store::flow_package::PackageApprovalState::Approved,
                2,
            )
            .unwrap();
        let row = fixture
            .store()
            .upsert_flow_instance(package, "head", Some(1), None, 3)
            .unwrap();
        fixture
            .store()
            .commit_flow_instance_marker(
                &row.flow_id,
                prefrontal_core_store::flow_instance::InstanceOp::Ensure { version: 1 },
                4,
            )
            .unwrap();
        assert!(fixture
            .store()
            .flow_instance_scope(&row.flow_id)
            .unwrap()
            .is_some());
    }
    fixture.sql(
        "CREATE TRIGGER forbid_flow_write BEFORE UPDATE ON flow_scope
         BEGIN SELECT RAISE(ABORT,'unexpected flow scope write'); END",
        &[],
    );
    let port = Arc::new(FakePort::default());
    let lines = Arc::new(Mutex::new(Vec::new()));
    let mut owner = fixture.owner(&port);
    owner.log = Arc::new(logged(&lines));
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    let expected = port.calls()[0].1.clone();
    assert_eq!(expected.len(), 1);
    assert!(expected[0].attributes.flow_id.is_none());
    assert!(matches!(
        owner.sync_once(2_000).await,
        SyncOutcome::Unchanged
    ));
    // A replacement publishes the same session set without reviving old flows.
    let mut replacement = fixture.owner(&port);
    replacement.log = Arc::new(logged(&lines));
    assert!(matches!(
        replacement.sync_once(3_000).await,
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(port.calls().last().unwrap().1, expected);
    assert!(!lines
        .lock()
        .unwrap()
        .iter()
        .any(|line| line.starts_with("flow scope registered:")));
}

/// Session tools as the production port answers them
/// (`manager_runtime/feature_adapters.rs`): a head from the in-memory snapshot of
/// its own session, a worker from the plan last sent to it or else its recorded plan.
struct RecordedPlanTools(Arc<AlfonsoCoreStore>);

impl crate::rich_ui_carrier::SessionToolsPort for RecordedPlanTools {
    fn session_tools(&self, row: &SessionScopeRow) -> Vec<crate::rich_ui_carrier::SessionTool> {
        (*self.shared_session_tools(row)).clone()
    }

    fn shared_session_tools(
        &self,
        row: &SessionScopeRow,
    ) -> Arc<Vec<crate::rich_ui_carrier::SessionTool>> {
        match row.kind {
            SessionScopeKind::Head => Arc::default(),
            SessionScopeKind::Worker => {
                crate::rich_ui_carrier::shared_sent_plan_tools(&row.scope_ref)
                    .or_else(|| crate::rich_ui_carrier::shared_recorded_tools(&self.0, row))
                    .unwrap_or_default()
            }
        }
    }

    fn try_session_plan_providers(
        &self,
        row: &SessionScopeRow,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        if row.kind == SessionScopeKind::Worker {
            return crate::rich_ui_carrier::recorded_plan_providers(&self.0, row);
        }
        Ok(crate::rich_ui_carrier::head_plan_providers(&self.0, row)?.unwrap_or_default())
    }
}

/// Store reads one scope set derivation makes once warm, for `heads` live heads
/// and as many workers with recorded plans, with a rich-UI carrier listed and the
/// daemon advertising bind proofs and idle-only replacement.
async fn warm_derivation_reads(heads: usize) -> usize {
    let fixture = Fixture::new(&format!("derivation-reads-{heads}"));
    let run = json!({"last_send":{"request":{"plan":{"composition":{"providers":[
        {"provider":"aft","tools":[{"name":"read","tags":[]}]}]}}}}})
    .to_string();
    for n in 0..heads {
        fixture.add_head(&format!("agent_{n}"), "opencode", &format!("ses_head_{n}"));
        let task = format!("bg_worker_{n}");
        fixture.launch(&task, &format!("ses_head_{n}"), Some("broca"));
        fixture.sql(
            "UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id=?2",
            &[run.as_str(), task.as_str()],
        );
    }
    let port = Arc::new(FakePort::default());
    *port.catalog.lock().unwrap() = Some(Ok(vec![json!({"module_id":"viewer",
        "capabilities":{"provides":[crate::rich_ui_carrier::CAPABILITY]},"nonce_verified":true})]));
    let owner = fixture
        .owner(&port)
        .with_session_tools_port(Arc::new(RecordedPlanTools(fixture.store().clone())))
        .with_bind_proof_supported(true)
        .with_replace_if_idle_supported(true);
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    let set = owner.read_set(1_000).unwrap();
    assert_eq!(
        set.iter().filter(|r| r.kind == ScopeKind::Worker).count(),
        heads
    );
    let before = fixture.store().connection_access_call_count();
    owner.derive_set(1_000).unwrap();
    fixture.store().connection_access_call_count() - before
}

#[tokio::test]
async fn derivation_reads_do_not_grow_with_live_sessions() {
    // Each head's staged registration and verifier, and each worker's plan token,
    // come from the one token read rather than a read per row.
    assert_eq!(
        warm_derivation_reads(1).await,
        warm_derivation_reads(6).await
    );
}
