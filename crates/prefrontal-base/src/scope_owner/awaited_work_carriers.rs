//! Per-sync carrier grants and the last accepted grants used during read failures.

use super::*;
use crate::rich_ui_carrier::{add_carrier, SessionToolsPort, MAX_CARRIER_TARGETS};
use std::collections::BTreeSet;

pub(super) type ProviderReads = HashMap<String, Option<BTreeSet<String>>>;
pub(super) type AcceptedListings = HashMap<String, (u64, BTreeSet<String>)>;

/// Each live session's tools and plan providers. The rows' change tokens are read
/// in one store read up front, instead of one read per row for its tools and
/// another for its providers, on each of the several input checks a sync pass makes.
#[allow(clippy::type_complexity)]
pub(super) fn read_session_inputs(
    store: &AlfonsoCoreStore,
    port: &dyn SessionToolsPort,
    rows: &[SessionScopeRow],
) -> (
    Vec<(String, Arc<Vec<crate::rich_ui_carrier::SessionTool>>)>,
    ProviderReads,
) {
    crate::rich_ui_carrier::with_session_tokens(store, rows, || {
        let tools = rows
            .iter()
            .map(|row| (row.scope_ref.clone(), port.shared_session_tools(row)))
            .collect();
        (tools, read_providers(port, rows))
    })
}

pub(super) fn read_providers(
    port: &dyn SessionToolsPort,
    rows: &[SessionScopeRow],
) -> ProviderReads {
    rows.iter()
        .map(|row| {
            (
                row.scope_ref.clone(),
                port.try_session_plan_providers(row).ok(),
            )
        })
        .collect()
}

#[derive(Default)]
pub(super) struct SessionCarrierListings {
    awaited_work: AcceptedListings,
    rich_ui: HashMap<String, ScopeCarrier>,
}

impl SessionCarrierListings {
    pub(super) fn add_awaited_work<P: ScopeSyncPort>(
        &mut self,
        owner: &ScopeOwner<P>,
        inputs: &ScopeInputs,
        row: &SessionScopeRow,
        record: &mut ScopeRecord,
    ) {
        // Save the rich-UI entry before merging so its outage fallback cannot
        // keep a prefrontal target that only the awaited-work plan granted.
        if let Some(entry) = find_carrier(&record.carriers, inputs.rich_ui_carrier.as_deref()) {
            self.rich_ui.insert(row.scope_ref.clone(), entry.clone());
        }
        let providers = match inputs.awaited_work_providers.get(&row.scope_ref) {
            Some(Some(providers)) => providers.clone(),
            Some(None) => {
                let state = owner.state.lock().expect("scope owner state poisoned");
                let Some((epoch, providers)) = state.awaited_work_listed.get(&row.scope_ref) else {
                    return;
                };
                if *epoch != row.scope_epoch {
                    return;
                }
                providers.clone()
            }
            None => return,
        };
        let listed: BTreeSet<_> = providers
            .into_iter()
            .filter(|provider| {
                let added = add_carrier(
                    &mut record.carriers,
                    ScopeCarrier::new(reserved(provider))
                        .with_targets(Some(vec![PREFRONTAL_MODULE_ID.to_owned()])),
                );
                if !added {
                    owner.log_rich_ui_once(
                        format!("awaited-work-limit-{provider}:{}", row.scope_ref),
                        || {
                            format!(
                                "awaited-work carrier {provider} on scope {} not widened: \
                                 adding {PREFRONTAL_MODULE_ID} would exceed {MAX_CARRIER_TARGETS} targets",
                                row.scope_ref
                            )
                        },
                    );
                }
                added
            })
            .collect();
        if !listed.is_empty() {
            self.awaited_work
                .insert(row.scope_ref.clone(), (row.scope_epoch, listed));
        }
    }

    /// Refused scopes keep their old entries. Omitted scopes no longer have grants.
    pub(super) fn remember(
        &self,
        state: &mut OwnerState,
        set: &[ScopeRecord],
        results: &[ScopeRecordResult],
    ) {
        let refused: HashSet<_> = results
            .iter()
            .filter(|result| result.outcome == ScopeRecordOutcome::Refused)
            .map(|result| result.scope_ref.as_str())
            .collect();
        let mut rich_ui = HashMap::new();
        let mut awaited_work = HashMap::new();
        for record in set {
            let scope_ref = &record.scope_ref;
            let (rich, work) = if refused.contains(scope_ref.as_str()) {
                (
                    state.rich_ui_listed.get(scope_ref),
                    state.awaited_work_listed.get(scope_ref),
                )
            } else {
                let rich = if matches!(record.kind, ScopeKind::Head | ScopeKind::Worker) {
                    self.rich_ui.get(scope_ref)
                } else {
                    find_carrier(&record.carriers, state.rich_ui_carrier.as_deref())
                };
                (rich, self.awaited_work.get(scope_ref))
            };
            if let Some(entry) = rich {
                rich_ui.insert(scope_ref.clone(), entry.clone());
            }
            if let Some(entry) = work {
                awaited_work.insert(scope_ref.clone(), entry.clone());
            }
        }
        state.rich_ui_listed = rich_ui;
        state.awaited_work_listed = awaited_work;
        state.forget_rich_ui_logs_except(set.iter().map(|record| record.scope_ref.as_str()));
    }
}

fn find_carrier<'a>(
    carriers: &'a [ScopeCarrier],
    module: Option<&str>,
) -> Option<&'a ScopeCarrier> {
    let principal = reserved(module?);
    carriers
        .iter()
        .find(|carrier| carrier.principal == principal)
}

impl<P: ScopeSyncPort> ScopeOwner<P> {
    /// The scope set derived from the live session rows. Each row's plan token,
    /// staged head registration and head bind-proof verifier come from one
    /// store read taken up front, instead of a read per row for each.
    pub(super) fn read_prepared_set(
        &self,
        now_ms: i64,
        inputs: &ScopeInputs,
        carriers: &mut SessionCarrierListings,
    ) -> Result<Vec<ScopeRecord>, String> {
        #[cfg(test)]
        {
            self.state
                .lock()
                .expect("scope owner state poisoned")
                .derivations += 1;
        }
        let rows = self
            .store
            .list_live_session_scopes()
            .map_err(|error| format!("read session scopes: {error}"))?;
        crate::rich_ui_carrier::with_derivation_tokens(&self.store, &rows.clone(), || {
            self.read_prepared_rows(now_ms, inputs, carriers, rows)
        })
    }

    pub(super) fn add_session_rich_ui_carrier(
        &self,
        row: &SessionScopeRow,
        carriers: &mut Vec<ScopeCarrier>,
    ) {
        let Some(port) = &self.session_tools_port else {
            return;
        };
        if self.keep_rich_ui_listing_while_unreadable(&row.scope_ref, carriers) {
            return;
        }
        // Without a carrier nothing can be listed: skip reading the tools.
        if self
            .state
            .lock()
            .expect("scope owner state poisoned")
            .rich_ui_carrier
            .is_none()
        {
            return;
        }
        let tools = port.shared_session_tools(row);
        let session = row
            .task_id
            .as_deref()
            .or(row.bound_session.as_deref())
            .unwrap_or(&row.scope_ref);
        self.add_rich_ui_carrier(
            carriers,
            &row.scope_ref,
            session,
            &tools,
            crate::rich_ui_carrier::hosting_runner(row.harness),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rich_ui_carrier::{plan_providers, recorded_plan_providers, SessionTool, VIEW_TAG};
    use crate::scope_owner::tests::{logged, FakePort, Fixture};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use subc_client_rs::HandlerOutcome;
    use subc_protocol::scope::ScopeStamp;

    const CORE: &str = PREFRONTAL_MODULE_ID;

    struct Plans {
        store: Arc<AlfonsoCoreStore>,
        head: Mutex<Value>,
        tools: Vec<SessionTool>,
    }

    impl SessionToolsPort for Plans {
        fn session_tools(&self, _row: &SessionScopeRow) -> Vec<SessionTool> {
            self.tools.clone()
        }

        fn try_session_plan_providers(
            &self,
            row: &SessionScopeRow,
        ) -> Result<BTreeSet<String>, String> {
            match row.kind {
                SessionScopeKind::Head => plan_providers(&self.head.lock().unwrap()),
                SessionScopeKind::Worker => recorded_plan_providers(&self.store, row),
            }
        }
    }

    fn plan(providers: &[&str]) -> Value {
        let providers: Vec<_> = providers
            .iter()
            .map(|provider| json!({"provider": provider, "tools": []}))
            .collect();
        json!({"composition": {"providers": providers}})
    }

    fn plans(fixture: &Fixture, head: &[&str], tools: Vec<SessionTool>) -> Arc<Plans> {
        Arc::new(Plans {
            store: fixture.store().clone(),
            head: Mutex::new(plan(head)),
            tools,
        })
    }

    fn viewer_catalog() -> Value {
        json!({"module_id":"viewer", "nonce_verified":true,
            "capabilities":{"provides":[crate::rich_ui_carrier::CAPABILITY]}})
    }

    fn record(set: &[ScopeRecord], kind: ScopeKind) -> &ScopeRecord {
        set.iter().find(|record| record.kind == kind).unwrap()
    }

    fn write_worker_plan(fixture: &Fixture, providers: &[&str]) {
        fixture
            .store()
            .set_task_substrate_run_json(
                "worker",
                Some(&json!({"refreshed_plan":plan(providers)}).to_string()),
                10,
            )
            .unwrap();
    }

    /// The production adapter's reads: a worker's tools and providers come from
    /// its recorded plan, a head's providers from its runner-head plan.
    struct StorePlans(Arc<AlfonsoCoreStore>);

    impl SessionToolsPort for StorePlans {
        fn session_tools(&self, row: &SessionScopeRow) -> Vec<SessionTool> {
            self.shared_session_tools(row).to_vec()
        }

        fn shared_session_tools(&self, row: &SessionScopeRow) -> Arc<Vec<SessionTool>> {
            match row.kind {
                SessionScopeKind::Worker => {
                    crate::rich_ui_carrier::shared_recorded_tools(&self.0, row).unwrap_or_default()
                }
                SessionScopeKind::Head => Arc::default(),
            }
        }

        fn try_session_plan_providers(
            &self,
            row: &SessionScopeRow,
        ) -> Result<BTreeSet<String>, String> {
            match row.kind {
                SessionScopeKind::Worker => recorded_plan_providers(&self.0, row),
                SessionScopeKind::Head => {
                    Ok(crate::rich_ui_carrier::head_plan_providers(&self.0, row)?
                        .unwrap_or_default())
                }
            }
        }
    }

    #[test]
    fn session_inputs_read_every_rows_tokens_in_one_store_read() {
        let fixture = Fixture::new("session-input-reads");
        for head in ["head-a", "head-b"] {
            fixture.add_head(head, "broca", &format!("ses_{head}"));
        }
        for worker in ["worker-a", "worker-b", "worker-c"] {
            fixture.launch(worker, "ses_head-a", Some("thalamus-opencode"));
            fixture
                .store()
                .set_task_substrate_run_json(
                    worker,
                    Some(&json!({"refreshed_plan": plan(&["charts"])}).to_string()),
                    10,
                )
                .unwrap();
        }
        let port = Arc::new(FakePort::default());
        let owner = fixture
            .owner(&port)
            .with_session_tools_port(Arc::new(StorePlans(fixture.store().clone())));
        // The first read fills the plan caches; later passes only check tokens.
        let first = owner.scope_inputs().unwrap();
        let reads = || fixture.store().connection_access_call_count();
        let before = reads();
        let again = owner.scope_inputs().unwrap();
        assert!(again == first, "unchanged inputs read the same");
        assert!(
            reads() - before <= 3,
            "the live rows, all their tokens and the input revision, not a read per row: {}",
            reads() - before
        );
        assert_eq!(
            again.awaited_work_providers[&fixture.task_ref("worker-a")],
            Some(BTreeSet::from(["charts".to_owned()]))
        );
        write_plan_for(&fixture, "worker-b", &["charts", "broca"]);
        let changed = owner.scope_inputs().unwrap();
        assert_eq!(
            changed.awaited_work_providers[&fixture.task_ref("worker-b")],
            Some(BTreeSet::from(["broca".to_owned(), "charts".to_owned()])),
            "a changed plan is read again under its new token"
        );
    }

    fn write_plan_for(fixture: &Fixture, task: &str, providers: &[&str]) {
        fixture
            .store()
            .set_task_substrate_run_json(
                task,
                Some(&json!({"refreshed_plan": plan(providers)}).to_string()),
                11,
            )
            .unwrap();
    }

    #[tokio::test]
    async fn live_head_and_worker_gain_carriers_on_the_next_sync() {
        let fixture = Fixture::new("awaited-work-live-scopes");
        fixture.add_head("head", "broca", "ses_head");
        fixture.launch("worker", "ses_head", Some("thalamus-opencode"));
        write_worker_plan(&fixture, &["charts", "broca"]);
        let original_plan = fixture
            .store()
            .task_recorded_plan("worker")
            .unwrap()
            .unwrap()
            .plan_json;
        let port = Arc::new(FakePort::default());
        assert!(matches!(
            fixture.owner(&port).sync_once(100).await,
            SyncOutcome::Sent { .. }
        ));
        let plans = plans(&fixture, &["charts", "broca", "cerebellum"], vec![]);
        let owner = fixture.owner(&port).with_session_tools_port(plans.clone());
        assert!(matches!(
            owner.sync_once(101).await,
            SyncOutcome::Sent { .. }
        ));
        fixture.add_head("another-head", "broca", "another-session");
        assert!(matches!(
            owner.sync_once(102).await,
            SyncOutcome::Sent { .. }
        ));

        let calls = port.calls();
        assert_eq!(calls.len(), 3);
        let worker_ref = fixture.task_ref("worker");
        for old in &calls[0].1 {
            for (_, set) in &calls[1..] {
                let upgraded = set
                    .iter()
                    .find(|row| row.scope_ref == old.scope_ref)
                    .unwrap();
                assert_eq!(upgraded.scope_epoch, old.scope_epoch);
                assert_eq!(
                    find_carrier(&upgraded.carriers, Some("charts")),
                    Some(&targeted("charts", &[CORE]))
                );
                if old.scope_ref == worker_ref {
                    // The alternate runner removes the bare Broca entry, then
                    // the worker plan grants Broca only the prefrontal target.
                    assert_eq!(
                        find_carrier(&upgraded.carriers, Some("broca")),
                        Some(&targeted("broca", &[CORE]))
                    );
                } else {
                    assert_eq!(
                        find_carrier(&upgraded.carriers, Some("broca")),
                        Some(&bare(reserved("broca")))
                    );
                    assert_eq!(
                        find_carrier(&upgraded.carriers, Some("cerebellum")),
                        Some(&targeted("cerebellum", &[CINGULATE, CORE]))
                    );
                }
            }
        }
        assert_eq!(
            fixture
                .store()
                .task_recorded_plan("worker")
                .unwrap()
                .unwrap()
                .plan_json,
            original_plan
        );
        assert_eq!(
            *plans.head.lock().unwrap(),
            plan(&["charts", "broca", "cerebellum"])
        );
    }

    #[tokio::test]
    async fn a_worker_plan_read_error_on_the_second_sync_preserves_its_scope_record() {
        static DENIED: AtomicUsize = AtomicUsize::new(0);
        let fixture = Fixture::new("awaited-work-plan-outage");
        fixture.add_head("head", "broca", "ses_head");
        fixture.launch("worker", "ses_head", Some("broca"));
        write_worker_plan(&fixture, &["charts"]);
        let port = Arc::new(FakePort::default());
        let owner = fixture
            .owner(&port)
            .with_session_tools_port(plans(&fixture, &[], vec![]));
        assert!(matches!(
            owner.sync_once(100).await,
            SyncOutcome::Sent { .. }
        ));

        // Force an actual publication during the outage, not just an unchanged pass.
        fixture.add_head("another-head", "broca", "another-session");
        fixture
            .store()
            .deny_sql_table_read("manager_task_run_structure", &DENIED);
        assert!(matches!(
            owner.sync_once(101).await,
            SyncOutcome::Sent { .. }
        ));
        fixture.store().clear_sql_fault();
        assert!(DENIED.load(Ordering::SeqCst) > 0);

        let calls = port.calls();
        let first = record(&calls[0].1, ScopeKind::Worker);
        assert_eq!(
            find_carrier(&first.carriers, Some("charts")),
            Some(&targeted("charts", &[CORE]))
        );
        // The daemon has no carrier, target, or epoch change to close a route for.
        assert_eq!(record(&calls[1].1, ScopeKind::Worker), first);
        write_worker_plan(&fixture, &[]);
        assert!(matches!(
            owner.sync_once(102).await,
            SyncOutcome::Sent { .. }
        ));
        assert!(find_carrier(
            &record(&port.calls()[2].1, ScopeKind::Worker).carriers,
            Some("charts")
        )
        .is_none());
    }

    #[tokio::test]
    async fn a_full_target_list_is_neither_widened_nor_evicted() {
        let fixture = Fixture::new("awaited-work-target-limit");
        fixture.add_head("head", "broca", "ses_head");
        let mut targets = vec!["broca".to_owned()];
        targets.extend((0..MAX_CARRIER_TARGETS - 1).map(|i| format!("tool{i:02}")));
        let tools = targets[1..]
            .iter()
            .map(|id| SessionTool::new(id, "view", &[VIEW_TAG]))
            .collect();
        let port = Arc::new(FakePort::default());
        *port.catalog.lock().unwrap() = Some(Ok(vec![viewer_catalog()]));
        let logs = Arc::new(Mutex::new(Vec::new()));
        let owner = fixture
            .owner(&port)
            .with_session_tools_port(plans(&fixture, &["viewer"], tools))
            .with_log(logged(&logs));
        assert!(matches!(
            owner.sync_once(100).await,
            SyncOutcome::Sent { .. }
        ));
        assert_eq!(
            find_carrier(
                &record(&port.calls()[0].1, ScopeKind::Head).carriers,
                Some("viewer")
            )
            .unwrap()
            .targets
            .as_ref(),
            Some(&targets)
        );
        assert!(logs
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("awaited-work carrier viewer")
                && line.contains("would exceed 16 targets")));
    }

    async fn call(fixture: &Fixture, scope: Option<&ScopeStamp>, request: Value) -> Value {
        match crate::awaited_work::serve(
            request["method"].as_str(),
            &serde_json::to_vec(&request).unwrap(),
            crate::awaited_work::Route {
                principal: Some(&reserved("viewer")),
                scope,
                module_id: CORE,
            },
            fixture.store(),
            100,
        )
        .await
        .unwrap()
        {
            HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
            error => panic!("awaited work {request} did not succeed: {error:?}"),
        }
    }

    #[tokio::test]
    async fn revocation_leaves_other_targets_and_an_open_item_finishable_on_any_route() {
        let fixture = Fixture::new("awaited-work-revoke");
        fixture.add_head("head", "broca", "ses_head");
        let plans = plans(
            &fixture,
            &["viewer"],
            vec![SessionTool::new("charts", "plot", &[VIEW_TAG])],
        );
        let port = Arc::new(FakePort::default());
        *port.catalog.lock().unwrap() = Some(Ok(vec![viewer_catalog()]));
        let owner = fixture.owner(&port).with_session_tools_port(plans.clone());
        assert!(matches!(
            owner.sync_once(100).await,
            SyncOutcome::Sent { .. }
        ));
        let calls = port.calls();
        let before = record(&calls[0].1, ScopeKind::Head);
        assert_eq!(
            find_carrier(&before.carriers, Some("viewer")),
            Some(&targeted("viewer", &["broca", "charts", CORE]))
        );
        let stamp = ScopeStamp::new(
            reserved(CORE),
            before.scope_ref.clone(),
            before.scope_epoch,
            ScopeKind::Head,
        );
        call(
            &fixture,
            None,
            json!({"method":"awaited_work.sync", "params":{"instance":"one","open":[]}}),
        )
        .await;
        let opened = call(&fixture, Some(&stamp), json!({"method":"awaited_work.open", "params":{"instance":"one","key":"job","label":"job"}})).await;
        assert_eq!(opened["item"]["state"], "open");

        *plans.head.lock().unwrap() = plan(&[]);
        *port.catalog.lock().unwrap() = Some(Err("catalog offline".into()));
        assert!(matches!(
            owner.sync_once(101).await,
            SyncOutcome::Sent { .. }
        ));
        let calls = port.calls();
        let after = record(&calls[1].1, ScopeKind::Head);
        let mut expected = before.clone();
        expected
            .carriers
            .iter_mut()
            .find(|c| c.principal == reserved("viewer"))
            .unwrap()
            .targets = Some(vec!["broca".into(), "charts".into()]);
        assert_eq!(after, &expected);
        let listed = call(
            &fixture,
            None,
            json!({"method":"awaited_work.list", "params":{}}),
        )
        .await;
        assert_eq!(listed["items"], json!([opened["item"]]));

        let finish = |summary| json!({"method":"awaited_work.finish", "params":{"instance":"one","key":"job","outcome":"done","summary":summary}});
        let done = call(&fixture, None, finish("ready")).await;
        assert_eq!(done["item"]["state"], "done");
        let other = ScopeStamp::new(reserved(CORE), "another-session", 1, ScopeKind::Worker);
        assert_eq!(
            call(&fixture, Some(&other), finish("not the first result")).await,
            done
        );
        let db = rusqlite::Connection::open(fixture.path()).unwrap();
        // The finished item is the durable result; a replay must not overwrite
        // its summary, mark it delivered, or queue a second result.
        let mut pending = db.prepare("SELECT owner_id, summary FROM awaited_work
            WHERE module_id='viewer' AND state='done' AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL").unwrap();
        let results = pending
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(results, vec![(before.scope_ref.clone(), "ready".into())]);
    }
}
