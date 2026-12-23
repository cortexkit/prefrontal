use super::*;
use subc_protocol::scope::{ScopeParent, ScopeStamp};

#[derive(Default)]
struct MetadataPort {
    sync: Arc<FakePort>,
    live: Mutex<Vec<ScopeStamp>>,
    describes: Mutex<Vec<(Principal, String)>>,
    incarnation: Mutex<String>,
}

impl MetadataPort {
    fn seed(&self, records: &[ScopeRecord], incarnation: &str) {
        *self.incarnation.lock().unwrap() = incarnation.into();
        *self.live.lock().unwrap() = records
            .iter()
            .map(|record| {
                serde_json::from_value(json!({
                    "owner": reserved(CORE),
                    "ref": record.scope_ref,
                    "scope_epoch": record.scope_epoch,
                    "kind": record.kind,
                    "attributes": record.attributes,
                    "owner_authorized": true,
                    "workdir": format!("/daemon/{}", record.scope_ref),
                    "project_id": "daemon-project",
                }))
                .unwrap()
            })
            .collect();
    }

    fn calls(&self) -> usize {
        self.describes.lock().unwrap().len()
    }
}

#[async_trait]
impl ScopeSyncPort for Arc<MetadataPort> {
    async fn scope_metadata_with_incarnation(
        &self,
        owner: Principal,
        scope_ref: String,
    ) -> Result<(Option<String>, Option<ScopeStamp>), ScopeCallError> {
        let scope = self.scope_metadata(owner, scope_ref).await?;
        Ok((Some(self.incarnation.lock().unwrap().clone()), scope))
    }

    async fn scope_metadata(
        &self,
        owner: Principal,
        scope_ref: String,
    ) -> Result<Option<ScopeStamp>, ScopeCallError> {
        self.describes
            .lock()
            .unwrap()
            .push((owner.clone(), scope_ref.clone()));
        Ok(self
            .live
            .lock()
            .unwrap()
            .iter()
            .find(|stamp| stamp.owner == owner && stamp.scope_ref == scope_ref)
            .cloned())
    }

    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        self.sync.scope_sync(generation, scopes).await
    }
}

fn owner(fixture: &Fixture, port: &Arc<MetadataPort>) -> ScopeOwner<Arc<MetadataPort>> {
    let mut owner = ScopeOwner::new(fixture.store().clone(), port.clone(), CORE);
    owner.scope_workdir_supported = true;
    owner.clock = Arc::new(|now| now);
    owner.coordinator = fixture.coordinator.clone();
    owner
}

#[tokio::test]
async fn unchanged_sync_pass_reuses_live_epoch_metadata_without_describes() {
    let fixture = Fixture::new("cached-describe-count");
    for index in 0..4 {
        fixture.add_head(
            &format!("head-{index}"),
            "opencode",
            &format!("session-{index}"),
        );
    }
    let port = Arc::new(MetadataPort::default());
    let owner = owner(&fixture, &port);
    let records = owner.read_set(1_000).unwrap();
    assert_eq!(records.len(), 4);
    port.seed(&records, "daemon-1");
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    let first = port.calls();
    assert_eq!(first, 4);
    assert_eq!(owner.sync_once(1_001).await, SyncOutcome::Unchanged);
    let second = port.calls() - first;
    println!("scope metadata describes per pass: initial={first}, unchanged={second}");
    assert_eq!(
        second, 0,
        "unchanged live scopes must not be described again"
    );
    let published = &port.sync.calls()[0].1;
    assert!(published.iter().all(|record| {
        record.workdir == Some(format!("/daemon/{}", record.scope_ref))
            && record.project_id.as_deref() == Some("daemon-project")
    }));
}

#[tokio::test]
async fn epoch_change_describes_only_the_changed_scope_and_drops_the_old_epoch() {
    let fixture = Fixture::new("cached-describe-epoch");
    fixture.add_head("first", "opencode", "first-session");
    fixture.add_head("second", "opencode", "second-session");
    let port = Arc::new(MetadataPort::default());
    let owner = owner(&fixture, &port);
    port.seed(&owner.read_set(1_000).unwrap(), "daemon-1");
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    fixture.move_head("first", "next-session");
    let records = owner.read_set(1_001).unwrap();
    port.seed(&records, "daemon-1");
    let before = port.calls();
    assert!(matches!(
        owner.sync_once(1_001).await,
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(port.calls() - before, 1);
    assert_eq!(owner.scope_metadata_cache.lock().await.len(), 2);
    assert_eq!(owner.sync_once(1_002).await, SyncOutcome::Unchanged);
    assert_eq!(port.calls() - before, 1);
}

#[tokio::test]
async fn observed_daemon_incarnation_change_clears_all_cached_metadata() {
    let fixture = Fixture::new("cached-describe-incarnation");
    let port = Arc::new(MetadataPort::default());
    let owner = owner(&fixture, &port);
    let mut records = vec![
        ScopeRecord::new("first", 1, ScopeKind::Head),
        ScopeRecord::new("second", 1, ScopeKind::Head),
    ];
    port.seed(&records, "daemon-1");
    owner.decorate_set(&mut records).await.unwrap();
    assert_eq!(port.calls(), 2);
    records[1].scope_epoch += 1;
    port.seed(&records, "daemon-2");
    owner.decorate_scope(&mut records[1], None).await.unwrap();
    assert_eq!(port.calls(), 3);
    assert_eq!(owner.scope_metadata_cache.lock().await.len(), 1);
    owner.decorate_scope(&mut records[0], None).await.unwrap();
    assert_eq!(port.calls(), 4, "the other scope must be re-described too");
    owner.decorate_set(&mut records).await.unwrap();
    assert_eq!(port.calls(), 4);
}

#[tokio::test]
async fn replacement_connection_starts_with_no_cached_metadata() {
    let fixture = Fixture::new("cached-describe-reconnect");
    let port = Arc::new(MetadataPort::default());
    let mut records = vec![ScopeRecord::new("head", 1, ScopeKind::Head)];
    port.seed(&records, "daemon-1");
    owner(&fixture, &port)
        .decorate_set(&mut records)
        .await
        .unwrap();
    port.seed(&records, "daemon-2");
    port.live.lock().unwrap()[0].workdir = Some("/replacement".into());
    let replacement = owner(&fixture, &port);
    replacement.decorate_set(&mut records).await.unwrap();
    assert_eq!(port.calls(), 2);
    assert_eq!(records[0].workdir.as_deref(), Some("/replacement"));
}

#[tokio::test]
async fn live_epoch_with_no_location_keeps_none_until_the_next_epoch() {
    let fixture = Fixture::new("cached-describe-no-location");
    let port = Arc::new(MetadataPort::default());
    let owner = owner(&fixture, &port);
    let mut records = vec![ScopeRecord::new("head", 1, ScopeKind::Head)];
    port.seed(&records, "daemon-1");
    {
        let mut live = port.live.lock().unwrap();
        live[0].workdir = None;
        live[0].project_id = None;
    }
    owner.decorate_set(&mut records).await.unwrap();
    port.seed(&records, "daemon-1");
    owner.decorate_set(&mut records).await.unwrap();
    assert_eq!(port.calls(), 1);
    assert_eq!(records[0].workdir, None);
    assert_eq!(records[0].project_id, None);
}

#[tokio::test]
async fn absent_or_different_epoch_is_not_cached_and_parent_fallback_is_preserved() {
    let fixture = Fixture::new("cached-describe-fallback");
    let port = Arc::new(MetadataPort::default());
    let owner = owner(&fixture, &port);
    let parent = ScopeRecord::new("parent", 1, ScopeKind::Head);
    port.seed(&[parent], "daemon-1");
    let mut run = ScopeRecord::new("run", 1, ScopeKind::Ephemeral)
        .with_attributes(
            subc_protocol::scope::ScopeAttributes::new().with_run_id(Some("run".into())),
        )
        .with_parent(Some(ScopeParent::new(reserved(CORE), "parent", 1)));
    owner.decorate_scope(&mut run, None).await.unwrap();
    assert_eq!(port.calls(), 2);
    owner.decorate_scope(&mut run, None).await.unwrap();
    assert_eq!(
        port.calls(),
        3,
        "missing run is retried; its live parent is cached"
    );
    assert_eq!(run.workdir.as_deref(), Some("/daemon/parent"));
    assert_eq!(run.project_id.as_deref(), Some("daemon-project"));
    let mut wrong_epoch = run.clone();
    wrong_epoch.scope_epoch = 2;
    port.seed(&[wrong_epoch], "daemon-1");
    for expected in [4, 5] {
        owner.decorate_scope(&mut run, None).await.unwrap();
        assert_eq!(port.calls(), expected, "a different live epoch is retried");
        assert_eq!(run.workdir.as_deref(), Some("/daemon/parent"));
    }
}

#[tokio::test]
async fn ended_scopes_are_evicted_from_the_live_set_and_on_apply_end() {
    let fixture = Fixture::new("cached-describe-end");
    let port = Arc::new(MetadataPort::default());
    let owner = owner(&fixture, &port);
    let mut records = vec![
        ScopeRecord::new("first", 1, ScopeKind::Head),
        ScopeRecord::new("second", 1, ScopeKind::Head),
    ];
    port.seed(&records, "daemon-1");
    owner.decorate_set(&mut records).await.unwrap();
    records.pop();
    owner.decorate_set(&mut records).await.unwrap();
    assert_eq!(port.calls(), 2);
    assert_eq!(owner.scope_metadata_cache.lock().await.len(), 1);
    // A failed end must not leave a cached live answer.
    assert!(owner
        .apply_run_scope(1, RunScopeChange::End(ScopeEnd::new("first", 1)))
        .await
        .is_err());
    assert_eq!(owner.scope_metadata_cache.lock().await.len(), 0);
    owner.decorate_set(&mut []).await.unwrap();
    assert_eq!(owner.scope_metadata_cache.lock().await.len(), 0);
}
