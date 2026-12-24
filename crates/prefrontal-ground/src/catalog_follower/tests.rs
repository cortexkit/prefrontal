use super::*;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::sync::mpsc;

const RUNNING: &[u8] =
    include_bytes!("../../../../test-vectors/catalog-state-v1/catalog-list.running.reply.json");
const REPLACED: &[u8] =
    include_bytes!("../../../../test-vectors/catalog-state-v1/catalog-list.replaced.reply.json");

struct FakeFeed(mpsc::UnboundedReceiver<CatalogWatchResponse>);
#[async_trait]
impl Feed for FakeFeed {
    async fn next(&mut self) -> Result<Option<CatalogWatchResponse>, CallError> {
        Ok(self.0.recv().await)
    }
}

struct Fake {
    catalog: Mutex<CatalogList>,
    reads: AtomicUsize,
    watches: AtomicUsize,
    epoch: AtomicU64,
    senders: Mutex<Vec<mpsc::UnboundedSender<CatalogWatchResponse>>>,
}

impl Fake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            catalog: Mutex::new(CatalogList {
                generation: 1,
                modules: vec![],
                subc_ops: vec![],
            }),
            reads: AtomicUsize::new(0),
            watches: AtomicUsize::new(0),
            epoch: AtomicU64::new(1),
            senders: Mutex::new(vec![]),
        })
    }
    fn push(&self, generation: u64) {
        self.push_response(CatalogWatchResponse::new(generation));
    }
    fn push_response(&self, response: CatalogWatchResponse) {
        self.senders
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .send(response)
            .unwrap();
    }
    fn count(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

#[tokio::test]
async fn catalog_state_recorded_watch_keeps_the_verified_carrier_through_drain() {
    use super::raw_probe_fixture::ACCEPTING;
    use crate::rich_ui_carrier::{CarrierChoice, CAPABILITY};

    let open: CatalogWatchResponse = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/catalog-state-v1/catalog-watch.open.stream-data.json"
    ))
    .unwrap();
    let advance: CatalogWatchResponse = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/catalog-state-v1/catalog-watch.advance.stream-data.json"
    ))
    .unwrap();
    let mut running: CatalogList = serde_json::from_slice(RUNNING).unwrap();
    let mut accepting: CatalogList = serde_json::from_slice(ACCEPTING).unwrap();
    assert_eq!(open.generation, running.generation);
    assert_eq!(advance.generation, accepting.generation);

    // The recording isn't of a verified carrier. Add the carrier declaration
    // to both entries and use distinct deployment marks on the live registration.
    for catalog in [&mut running, &mut accepting] {
        catalog.modules[0]
            .capabilities
            .as_mut()
            .unwrap()
            .provides
            .push(CAPABILITY.into());
    }
    let running_entry = &mut running.modules[0];
    running_entry.nonce_verified = true;
    running_entry.first_party = Some(true);
    running_entry.origin = Some(subc_control::CatalogOrigin::Development);
    running_entry.incarnation = Some("old-registry-incarnation".into());
    running_entry.approved_declarations_digest = Some("old-approved".into());
    running_entry.effective_declarations_digest = Some("old-effective".into());
    running_entry.requested_declarations_digest = Some("old-requested".into());
    let running_entry = running_entry.clone();

    let port = Fake::new();
    *port.catalog.lock().unwrap() = running;
    let follower = Arc::new(Follower::default());
    let baseline = follower.list(port.as_ref()).await.unwrap();
    let carrier = CarrierChoice::One("sample-reader".into());
    assert_eq!(baseline.answers.as_ref().unwrap().rich_ui_carrier, carrier);

    let task = tokio::spawn(follower.clone().follow(port.clone()));
    until(|| port.watches.load(Ordering::SeqCst) == 1).await;
    port.push_response(open);
    until(|| follower.snapshot(1).is_some()).await;
    assert_eq!(port.count(), 1, "the opening push already has a baseline");

    let accepting_generation = advance.generation;
    *port.catalog.lock().unwrap() = accepting;
    port.push_response(advance);
    until(|| follower.snapshot(1).unwrap().generation == accepting_generation).await;
    let snapshot = follower.snapshot(1).unwrap();
    let entry = &snapshot.modules[0];
    assert_eq!(snapshot.answers.as_ref().unwrap().rich_ui_carrier, carrier);
    assert!(contains(&snapshot, "sample-reader", "read"));
    assert!(contains_management_operation(
        &snapshot,
        "sample-reader",
        "route.bind"
    ));
    assert!(contains(&snapshot, "sample-reader", "accepting-drain/v1"));
    assert_eq!(
        crate::catalog_follower::capability_server::select_capability(
            &snapshot.modules_json().unwrap(),
            "accepting-drain/v1",
        ),
        Some("sample-reader"),
    );
    assert_eq!(entry.state, Some(subc_control::CatalogState::Restarting));
    assert!(!entry.ready);
    assert_eq!(entry.first_party, running_entry.first_party);
    assert_eq!(entry.origin, running_entry.origin);
    assert_eq!(entry.incarnation, running_entry.incarnation);
    assert_eq!(
        entry.approved_declarations_digest,
        running_entry.approved_declarations_digest
    );
    assert_eq!(
        entry.effective_declarations_digest,
        running_entry.effective_declarations_digest
    );
    assert_eq!(
        entry.requested_declarations_digest,
        running_entry.requested_declarations_digest
    );

    let replaced: CatalogList = serde_json::from_slice(REPLACED).unwrap();
    let generation = replaced.generation;
    *port.catalog.lock().unwrap() = replaced.clone();
    port.push(generation);
    until(|| follower.snapshot(1).unwrap().generation == generation).await;
    let snapshot = follower.snapshot(1).unwrap();
    assert_eq!(snapshot.modules[0].module_version.as_deref(), Some("0.1.1"));
    assert!(snapshot.modules[0].ready);
    assert!(
        !snapshot.modules[0].nonce_verified,
        "replacement used old marks"
    );
    assert_eq!(snapshot.modules[0], replaced.modules[0]);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn catalog_state_does_not_carry_marks_past_a_gap_or_disconnect() {
    use super::raw_probe_fixture::WARMING;
    use subc_control::CatalogState;

    enum Gap {
        TerminalRow,
        MissingRow,
        Disconnect,
    }
    for gap in [Gap::TerminalRow, Gap::MissingRow, Gap::Disconnect] {
        let port = Fake::new();
        let follower = Follower::default();
        let mut running: CatalogList = serde_json::from_slice(RUNNING).unwrap();
        running.modules[0].nonce_verified = true;
        let mut starting: CatalogList = serde_json::from_slice(WARMING).unwrap();
        // Starting is documented but not recorded; vary only the state of the row.
        starting.modules[0].state = Some(CatalogState::Starting);
        *port.catalog.lock().unwrap() = starting.clone();
        let cold = follower.list(port.as_ref()).await.unwrap();
        assert!(
            !cold.modules[0].nonce_verified,
            "no running entry has been seen"
        );

        *port.catalog.lock().unwrap() = running;
        follower.list(port.as_ref()).await.unwrap();
        *port.catalog.lock().unwrap() = starting.clone();
        let warm = follower.list(port.as_ref()).await.unwrap();
        assert!(warm.modules[0].nonce_verified);
        assert!(!warm.modules[0].ready);
        match gap {
            Gap::TerminalRow | Gap::MissingRow => {
                let mut gone = starting.clone();
                if matches!(gap, Gap::TerminalRow) {
                    gone.modules[0].state = Some(CatalogState::Stopped);
                } else {
                    gone.modules.clear();
                }
                *port.catalog.lock().unwrap() = gone;
                assert!(follower
                    .list(port.as_ref())
                    .await
                    .unwrap()
                    .modules
                    .is_empty());
            }
            Gap::Disconnect => {
                follower.disconnected();
                port.epoch.store(2, Ordering::SeqCst);
            }
        }
        *port.catalog.lock().unwrap() = starting;
        let after_gap = follower.list(port.as_ref()).await.unwrap();
        assert!(!after_gap.modules[0].nonce_verified);
    }
}

#[tokio::test]
async fn chat_deliver_trusts_restarting_marks_only_after_a_verified_running_entry() {
    let port = Fake::new();
    let follower = Follower::default();
    let mut running: CatalogList = serde_json::from_slice(RUNNING).unwrap();
    let mut restarting: CatalogList =
        serde_json::from_slice(super::raw_probe_fixture::ACCEPTING).unwrap();
    for catalog in [&mut running, &mut restarting] {
        catalog.modules[0]
            .capabilities
            .as_mut()
            .unwrap()
            .provides
            .push("chat-gateway/v1".into());
    }
    running.modules[0].nonce_verified = true;
    running.modules[0].first_party = Some(true);
    restarting.modules[0].nonce_verified = false;
    restarting.modules[0].first_party = None;
    let admitted = |snapshot: &CatalogSnapshot| {
        crate::catalog_follower::chat_gateway::catalog_admits(
            "sample-reader",
            &snapshot.modules_json().unwrap(),
        )
    };

    *port.catalog.lock().unwrap() = restarting.clone();
    assert!(!admitted(
        follower.list(port.as_ref()).await.unwrap().as_ref()
    ));
    *port.catalog.lock().unwrap() = running;
    assert!(admitted(
        follower.list(port.as_ref()).await.unwrap().as_ref()
    ));
    *port.catalog.lock().unwrap() = restarting;
    let observed = follower.list(port.as_ref()).await.unwrap();
    assert!(!observed.modules[0].ready);
    assert!(admitted(&observed));
}

#[async_trait]
impl Port for Fake {
    async fn list(&self) -> Result<CatalogList, CallError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(self.catalog.lock().unwrap().clone())
    }
    async fn watch(&self) -> Result<Box<dyn Feed>, CallError> {
        let (send, recv) = mpsc::unbounded_channel();
        self.senders.lock().unwrap().push(send);
        self.watches.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(FakeFeed(recv)))
    }
    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }
}

async fn until(mut predicate: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if predicate() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("follower did not settle");
}

#[tokio::test]
async fn catalog_watch_notifies_after_refresh_and_on_disconnect() {
    let port = Fake::new();
    let follower = Arc::new(Follower::default());
    follower.list(port.as_ref()).await.unwrap();
    let task = tokio::spawn(follower.clone().follow(port.clone()));
    until(|| port.watches.load(Ordering::SeqCst) == 1).await;
    port.push(1);
    until(|| follower.snapshot(1).is_some()).await;
    let mut changes = follower.changes.subscribe();
    port.catalog.lock().unwrap().generation = 2;
    port.push(2);
    changes.changed().await.unwrap();
    assert_eq!(follower.snapshot(1).unwrap().generation, 2);
    follower.disconnected();
    changes.changed().await.unwrap();
    assert!(follower.snapshot(1).is_none());
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn catalog_flow_sweeps_share_one_snapshot_and_one_card_catalog() {
    let port = Fake::new();
    let basal = serde_json::from_value(serde_json::json!({
        "module_id": "basal", "roles": [], "control_ops": [],
        "capabilities": {"provides": ["flow-approvals/v1"]}
    }))
    .unwrap();
    port.catalog.lock().unwrap().modules.push(basal);
    let follower = Arc::new(Follower::default());
    let task = tokio::spawn(follower.clone().follow(port.clone()));
    until(|| port.watches.load(Ordering::SeqCst) == 1).await;
    port.push(1);
    until(|| follower.snapshot(1).is_some()).await;
    let baseline = follower.snapshot(1).unwrap();
    for _ in 0..2 {
        // The entry owner check plus each agent's owner check.
        for _ in 0..41 {
            let snapshot = follower.catalog_for(port.as_ref(), "", "").await.unwrap();
            assert!(snapshot.basal_owner);
            assert!(Arc::ptr_eq(&baseline, &snapshot));
        }
        assert_eq!(follower.snapshot_builds.load(Ordering::Relaxed), 1);
    }
    assert_eq!(port.count(), 1);
    {
        let _read = follower.reads.lock().await;
        assert!(Arc::ptr_eq(
            &baseline,
            &follower.refresh_locked(port.as_ref()).await.unwrap()
        ));
    }

    port.catalog.lock().unwrap().generation = 2;
    port.catalog.lock().unwrap().modules.clear();
    port.push(2);
    until(|| follower.snapshot(1).is_some_and(|s| s.generation == 2)).await;
    let changed = follower.snapshot(1).unwrap();
    assert!(!changed.basal_owner);
    assert!(!Arc::ptr_eq(&baseline, &changed));
    assert_eq!(follower.snapshot_builds.load(Ordering::Relaxed), 2);

    port.epoch.store(2, Ordering::SeqCst);
    port.senders.lock().unwrap().clear();
    until(|| port.watches.load(Ordering::SeqCst) == 2).await;
    assert!(follower.snapshot(2).is_none());
    port.push(2);
    until(|| follower.snapshot(2).is_some()).await;
    assert_eq!(follower.snapshot_builds.load(Ordering::Relaxed), 3);
    task.abort();
    let _ = task.await;
}

#[tokio::test(start_paused = true)]
async fn generations_coalesce_and_reconnect_opens_a_fresh_watch_and_list() {
    let port = Fake::new();
    let follower = Arc::new(Follower::default());
    follower.list(port.as_ref()).await.unwrap();
    assert_eq!(port.count(), 1);
    let task = tokio::spawn(follower.clone().follow(port.clone()));
    until(|| port.watches.load(Ordering::SeqCst) == 1).await;
    port.push(1);
    until(|| follower.snapshot(1).is_some()).await;
    assert_eq!(
        port.count(),
        1,
        "first generation is already covered by startup read"
    );
    for _ in 0..50 {
        follower.list(port.as_ref()).await.unwrap();
    }
    assert_eq!(
        port.count(),
        1,
        "requests read the snapshot, not catalog.list"
    );

    port.catalog.lock().unwrap().generation = 2;
    port.push(2);
    until(|| follower.snapshot(1).is_some_and(|s| s.generation == 2)).await;
    assert_eq!(port.count(), 2);
    port.catalog.lock().unwrap().generation = 4;
    port.push(3);
    port.push(4);
    until(|| follower.snapshot(1).is_some_and(|s| s.generation == 4)).await;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(port.count(), 3, "one read covers a coalesced burst");

    port.epoch.store(2, Ordering::SeqCst);
    port.catalog.lock().unwrap().generation = 1;
    port.senders.lock().unwrap().clear();
    until(|| port.watches.load(Ordering::SeqCst) == 2).await;
    assert!(follower.snapshot(2).is_none());
    port.push(1);
    until(|| follower.snapshot(2).is_some()).await;
    assert_eq!(port.count(), 4, "a reconnect always takes a fresh list");
    assert_eq!(follower.list(port.as_ref()).await.unwrap().generation, 1);
    task.abort();
    let _ = task.await;
}

#[tokio::test(start_paused = true)]
async fn misses_read_through_once_per_key_and_watch_down_uses_the_old_path() {
    let port = Fake::new();
    let follower = Arc::new(Follower::default());
    follower.list(port.as_ref()).await.unwrap();
    follower.list(port.as_ref()).await.unwrap();
    assert_eq!(port.count(), 2, "no watch preserves uncached reads");
    let task = tokio::spawn(follower.clone().follow(port.clone()));
    until(|| port.watches.load(Ordering::SeqCst) == 1).await;
    port.push(1);
    until(|| follower.snapshot(1).is_some()).await;
    for _ in 0..50 {
        follower
            .catalog_for(port.as_ref(), "new-provider", "query")
            .await
            .unwrap();
    }
    assert_eq!(
        port.count(),
        3,
        "a permanent miss has one read-through, not fifty"
    );
    tokio::time::advance(MISS_BACKOFF).await;
    port.catalog
        .lock()
        .unwrap()
        .modules
        .push(subc_control::CatalogEntry::new(
            "new-provider",
            vec![],
            vec!["query".into()],
        ));
    assert!(contains(
        &follower
            .catalog_for(port.as_ref(), "new-provider", "query")
            .await
            .unwrap(),
        "new-provider",
        "query"
    ));
    assert_eq!(port.count(), 4);
    follower.disconnected();
    follower.list(port.as_ref()).await.unwrap();
    follower.list(port.as_ref()).await.unwrap();
    assert_eq!(port.count(), 6);
    task.abort();
    let _ = task.await;
}

#[tokio::test(start_paused = true)]
async fn expired_catalog_misses_return_to_baseline_without_revisiting_keys() {
    let port = Fake::new();
    let follower = Follower::default();
    follower.list(port.as_ref()).await.unwrap();
    follower.state.lock().unwrap().open = true;
    let baseline = follower.state.lock().unwrap().misses.len();

    for batch in 0..16 {
        for item in 0..8 {
            let module = format!("absent-{batch}-{item}");
            follower
                .catalog_for(port.as_ref(), &module, "query")
                .await
                .unwrap();
        }
        assert_eq!(follower.state.lock().unwrap().misses.len(), baseline + 8);
        tokio::time::advance(MISS_BACKOFF).await;
    }

    follower.refresh_locked(port.as_ref()).await.unwrap();
    assert_eq!(follower.state.lock().unwrap().misses.len(), baseline);
}

#[tokio::test(start_paused = true)]
async fn legacy_cadence_until_delivery_then_ten_minute_backstop() {
    assert_eq!(
        backstop(false, Duration::from_secs(30)),
        Duration::from_secs(30)
    );
    assert_eq!(
        backstop(false, Duration::from_secs(60)),
        Duration::from_secs(60)
    );
    let port = Fake::new();
    let follower = Arc::new(Follower::default());
    let task = tokio::spawn(follower.clone().follow(port.clone()));
    until(|| port.watches.load(Ordering::SeqCst) == 1).await;
    follower.list(port.as_ref()).await.unwrap();
    port.push(1);
    until(|| follower.snapshot(1).is_some()).await;
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::task::yield_now().await;
    assert_eq!(port.count(), 1);
    tokio::time::advance(BACKSTOP - Duration::from_secs(60)).await;
    until(|| port.count() == 2).await;
    task.abort();
    let _ = task.await;
}

#[tokio::test(start_paused = true)]
async fn all_modules_requests_reuse_an_empty_snapshot_without_a_read_through() {
    let port = Fake::new();
    let follower = Arc::new(Follower::default());
    let task = tokio::spawn(follower.clone().follow(port.clone()));
    until(|| port.watches.load(Ordering::SeqCst) == 1).await;
    port.push(1);
    until(|| follower.snapshot(1).is_some()).await;
    for _ in 0..50 {
        assert!(follower
            .catalog_for(port.as_ref(), "", "")
            .await
            .unwrap()
            .modules
            .is_empty());
    }
    assert_eq!(
        port.count(),
        1,
        "a complete empty catalog is not a missing provider"
    );
    task.abort();
    let _ = task.await;
}

#[test]
fn operation_lookups_recognize_management_roles_not_only_daemon_control_ops() {
    let catalog: CatalogList = serde_json::from_value(serde_json::json!({
        "generation": 1,
        "modules": [{"module_id":"provider", "control_ops":[], "roles":[{
            "role":"management_surface", "operations":[{"name":"query","kind":"query"}],
            "config_schema":{}, "observability":[], "identity_scope":[]
        }]}]
    }))
    .unwrap();
    assert!(contains(&catalog, "provider", "query"));
    assert!(!contains(&catalog, "other", "query"));
    assert!(!contains(&catalog, "provider", "missing"));
}

/// The 5 s flow recovery asks whether any module serves flow instances, and every scope
/// sync pass asks which module carries rich UI. Each snapshot answers both when it is
/// built, the same way the module documents answer them, so repeated reads share the
/// answers instead of converting the catalog to JSON again.
#[tokio::test]
async fn catalog_answers_are_computed_once_per_snapshot() {
    let port = Fake::new();
    let flows = serde_json::from_value(serde_json::json!({
        "module_id": "basal", "control_ops": [], "roles": [{
            "role": "management_surface",
            "operations": [{"name": "flow.instance.live", "kind": "query"}],
            "config_schema": {}, "observability": [], "identity_scope": []
        }]
    }))
    .unwrap();
    let carrier = serde_json::from_value(serde_json::json!({
        "module_id": "aft", "control_ops": [], "roles": [], "nonce_verified": true,
        "capabilities": {"provides": [crate::rich_ui_carrier::CAPABILITY]}
    }))
    .unwrap();
    port.catalog
        .lock()
        .unwrap()
        .modules
        .extend([flows, carrier]);
    let follower = Arc::new(Follower::default());
    let baseline = follower.list(port.as_ref()).await.unwrap();
    let answers = baseline.answers.clone().unwrap();
    assert!(answers.serves_flow_instances);
    assert_eq!(
        answers.rich_ui_carrier,
        crate::rich_ui_carrier::CarrierChoice::One("aft".into())
    );
    assert_eq!(
        answers,
        CatalogAnswers::from_modules(&baseline.modules_json().unwrap()),
        "the snapshot answers as the module documents do"
    );
    for _ in 0..10 {
        let snapshot = follower.list(port.as_ref()).await.unwrap();
        assert!(Arc::ptr_eq(&baseline, &snapshot));
    }
    assert_eq!(follower.snapshot_builds.load(Ordering::Relaxed), 1);

    // A new catalog without either module gets answers of its own.
    port.catalog.lock().unwrap().generation = 2;
    port.catalog.lock().unwrap().modules.clear();
    let changed = {
        let _read = follower.reads.lock().await;
        follower.refresh_locked(port.as_ref()).await.unwrap()
    };
    assert_eq!(
        changed.answers,
        Ok(CatalogAnswers {
            serves_flow_instances: false,
            flow_template_providers: Default::default(),
            rich_ui_carrier: crate::rich_ui_carrier::CarrierChoice::None,
            tool_display_server: None,
            wake_display_server: None,
            consent_providers: Default::default(),
        })
    );
}

#[tokio::test]
async fn consent_answer_reuses_the_snapshot_and_updates_on_watch_change() {
    let port = Fake::new();
    let module = |id, cap| {
        serde_json::from_value(serde_json::json!({
            "module_id": id, "control_ops": [], "roles": [],
            "capabilities": {"provides": [crate::consent_client::CAPABILITY, cap]}
        }))
        .unwrap()
    };
    port.catalog.lock().unwrap().modules = vec![module("cingulate", "cap/v1")];
    let follower = Arc::new(Follower::default());
    let task = tokio::spawn(follower.clone().follow(port.clone()));
    until(|| port.watches.load(Ordering::SeqCst) == 1).await;
    port.push(1);
    until(|| follower.snapshot(1).is_some()).await;

    let read = || follower.catalog_for(port.as_ref(), "", crate::consent_client::CAPABILITY);
    for _ in 0..20 {
        let answer = read().await.unwrap().consent_catalog().unwrap();
        assert_eq!(answer.generation, Some(1));
        assert_eq!(answer.sole_provider(), Some("cingulate"));
        assert_eq!(answer.capabilities("cingulate"), ["consent/v1", "cap/v1"]);
    }
    assert_eq!(port.count(), 1);
    assert_eq!(follower.snapshot_builds.load(Ordering::Relaxed), 1);

    {
        let mut catalog = port.catalog.lock().unwrap();
        catalog.generation = 2;
        catalog.modules = vec![module("cingulate", "cap/v2"), module("second", "other/v1")];
    }
    port.push(2);
    until(|| {
        follower
            .snapshot(1)
            .is_some_and(|snapshot| snapshot.generation == 2)
    })
    .await;
    let answer = read().await.unwrap().consent_catalog().unwrap();
    assert_eq!(answer.generation, Some(2));
    assert_eq!(answer.sole_provider(), None);
    assert_eq!(answer.capabilities("cingulate"), ["consent/v1", "cap/v2"]);
    assert_eq!(answer.capabilities("second"), ["consent/v1", "other/v1"]);
    assert_eq!(port.count(), 2);
    task.abort();
    let _ = task.await;
}
