//! Entorhinal's KV keys wake independent cache refreshes, never identity sync.

use cortexkit_bus_nats::{NatsConnection, NatsRegisterWatchChange};
use cortexkit_bus_trait::{Register, RegisterEntry, RegisterUpdate, WatchEvent};
use futures_util::{Stream, StreamExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{watch, Notify};

const POLL: Duration = Duration::from_secs(5);
const BACKSTOP: Duration = Duration::from_secs(300);
const IO_TIMEOUT: Duration = Duration::from_secs(10);

pub struct Refresh {
    changed: Arc<Notify>,
    live: watch::Sender<bool>,
}

impl Default for Refresh {
    fn default() -> Self {
        Self {
            changed: Arc::default(),
            live: watch::channel(false).0,
        }
    }
}

impl Refresh {
    pub fn changed(&self) -> Arc<Notify> {
        Arc::clone(&self.changed)
    }

    /// Cadence changes interrupt an existing backstop sleep, including on loss
    /// of the watch. They do not by themselves request another cache read.
    pub async fn wait(&self) {
        let mut live = self.live.subscribe();
        loop {
            let delay = if *live.borrow_and_update() {
                BACKSTOP
            } else {
                POLL
            };
            tokio::select! {
                _ = self.changed.notified() => return,
                _ = tokio::time::sleep(delay) => return,
                _ = live.changed() => {},
            }
        }
    }
}

#[derive(Default)]
pub struct Changes {
    registry: Arc<Refresh>,
    profile: Arc<Refresh>,
    catalog_install: Arc<Refresh>,
    catalog_installed: Arc<Refresh>,
    catalog_markers: Mutex<Option<CatalogMarkers>>,
    agent_waiting: Arc<Notify>,
    project_removal: Arc<Refresh>,
}

#[derive(Default, PartialEq, Eq)]
struct CatalogMarkers {
    install: Option<MarkerValue>,
    status: Option<MarkerValue>,
}

impl CatalogMarkers {
    fn get_mut(&mut self, key: &str) -> Option<&mut Option<MarkerValue>> {
        match key {
            "catalog.install" => Some(&mut self.install),
            "catalog.status" => Some(&mut self.status),
            _ => None,
        }
    }
}

#[derive(PartialEq, Eq)]
enum MarkerValue {
    Json(serde_json::Value),
    Unparsed(Vec<u8>),
}

impl From<&[u8]> for MarkerValue {
    fn from(bytes: &[u8]) -> Self {
        match serde_json::from_slice(bytes) {
            Ok(value) => Self::Json(value),
            Err(_) => Self::Unparsed(bytes.to_vec()),
        }
    }
}

impl Changes {
    pub fn registry(&self) -> Arc<Refresh> {
        Arc::clone(&self.registry)
    }

    pub fn profile(&self) -> Arc<Refresh> {
        Arc::clone(&self.profile)
    }

    pub fn catalog_install(&self) -> Arc<Refresh> {
        Arc::clone(&self.catalog_install)
    }

    pub fn catalog_installed(&self) -> Arc<Refresh> {
        Arc::clone(&self.catalog_installed)
    }

    pub fn agent_waiting(&self) -> Arc<Notify> {
        Arc::clone(&self.agent_waiting)
    }

    /// Moves when Agents and Projects records a project removal receipt.
    pub fn project_removal(&self) -> Arc<Refresh> {
        Arc::clone(&self.project_removal)
    }

    fn lost(&self) {
        for refresh in [
            &self.registry,
            &self.profile,
            &self.catalog_install,
            &self.catalog_installed,
            &self.project_removal,
        ] {
            refresh.live.send_if_modified(|live| {
                let changed = *live;
                *live = false;
                changed
            });
        }
    }

    fn established(&self, entries: &[RegisterEntry]) {
        self.lost();
        self.registry.changed.notify_one();
        self.profile.changed.notify_one();
        self.agent_waiting.notify_one();
        // A receipt recorded while the watch was down has no live update.
        self.project_removal.changed.notify_one();
        let mut snapshot = CatalogMarkers::default();
        for entry in entries {
            if let Some(marker) = snapshot.get_mut(&entry.key) {
                *marker = Some(MarkerValue::from(entry.value.as_slice()));
            }
        }
        let mut previous = self.catalog_markers.lock().unwrap();
        if previous.as_ref() != Some(&snapshot) {
            *previous = Some(snapshot);
            // The first snapshot closes the gap between the startup read and the watch.
            self.catalog_install.changed.notify_one();
            self.catalog_installed.changed.notify_one();
        }
    }

    fn observe(&self, key: &str, value: Option<&[u8]>) {
        let (refresh, changed) = match key {
            "registry" => (&self.registry, true),
            "profile" => (&self.profile, true),
            "project.removal" => (&self.project_removal, true),
            "agent.waiting" => {
                self.agent_waiting.notify_one();
                return;
            }
            "catalog.install" | "catalog.status" => {
                let mut markers = self.catalog_markers.lock().unwrap();
                let previous = markers.get_or_insert_with(CatalogMarkers::default);
                let previous = previous.get_mut(key).unwrap();
                let next = value.map(MarkerValue::from);
                // Entorhinal's status counter can go down after a restart.
                let changed = *previous != next;
                *previous = next;
                (&self.catalog_install, changed)
            }
            // Ignore agents: IdentityPull already long-polls Entorhinal's
            // agent.changes op within its own identity sync epoch.
            _ => return,
        };
        // Staging and display reads have separate waiters; neither can take
        // the other's pending refresh when an install or status changes.
        let display =
            matches!(key, "catalog.install" | "catalog.status").then_some(&self.catalog_installed);
        for refresh in std::iter::once(refresh).chain(display) {
            refresh.live.send_if_modified(|live| {
                let changed = !*live;
                *live = true;
                changed
            });
            if changed {
                refresh.changed.notify_one();
            }
        }
    }
}

async fn consume<S, E>(mut updates: S, changes: &Changes) -> Result<(), String>
where
    S: Stream<Item = Result<NatsRegisterWatchChange, E>> + Unpin,
    E: std::fmt::Display,
{
    let result = async {
        let mut snapshot_revision = None;
        while let Some(update) = updates.next().await {
            match update.map_err(|e| e.to_string())? {
                NatsRegisterWatchChange::Event(WatchEvent::Snapshot { revision, entries }) => {
                    snapshot_revision = Some(revision);
                    changes.established(&entries);
                }
                NatsRegisterWatchChange::Event(WatchEvent::Update(update)) => {
                    let (key, revision, value) = match &update {
                        RegisterUpdate::Put(entry) => (
                            entry.key.as_str(),
                            entry.revision,
                            Some(entry.value.as_slice()),
                        ),
                        RegisterUpdate::Delete(entry) => (entry.key.as_str(), entry.revision, None),
                    };
                    // Previously deleted keys arrive as updates after the snapshot.
                    // Only newer revisions can wake a read or slow polling.
                    if snapshot_revision.is_some_and(|snapshot| revision > snapshot) {
                        changes.observe(key, value);
                    }
                }
                NatsRegisterWatchChange::BucketReset { bucket } => {
                    // Reopen before waking the placement and profile reads.
                    return Err(format!("bucket {bucket} was reset"));
                }
                _ => {}
            }
        }
        Ok(())
    }
    .await;
    changes.lost();
    result
}

pub struct WatchTask {
    task: tokio::task::JoinHandle<()>,
    changes: Arc<Changes>,
}

impl Drop for WatchTask {
    fn drop(&mut self) {
        self.task.abort();
        self.changes.lost();
    }
}

pub fn spawn(
    connection: NatsConnection,
    account: &cortexkit_bus_naming::AccountNames,
    changes: Arc<Changes>,
) -> WatchTask {
    let bucket = account.module_bucket_name("entorhinal", "changes");
    let state = Arc::clone(&changes);
    let task = tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);
        loop {
            let connect = async {
                let bucket = bucket.as_ref().map_err(|e| e.to_string())?;
                let register = connection
                    .register(bucket.as_str())
                    .await
                    .map_err(|e| e.to_string())?;
                register.watch("").await.map_err(|e| e.to_string())
            };
            match tokio::time::timeout(IO_TIMEOUT, connect).await {
                Ok(Ok(watch)) => {
                    let started = tokio::time::Instant::now();
                    let updates = futures_util::stream::unfold(watch, |mut watch| async move {
                        let update = watch.next_change().await;
                        Some((update, watch))
                    });
                    if let Err(error) = consume(Box::pin(updates), &state).await {
                        tracing::warn!(%error, "Entorhinal change watch ended");
                    }
                    if started.elapsed() >= Duration::from_secs(60) {
                        backoff = Duration::from_secs(1);
                    }
                }
                _ => state.lost(),
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(BACKSTOP);
        }
    });
    WatchTask { task, changes }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_bus_trait::{Revision, Tombstone};
    use futures_util::FutureExt;
    use tokio::sync::mpsc;

    type Update = Result<NatsRegisterWatchChange, &'static str>;

    fn snapshot() -> Update {
        Ok(NatsRegisterWatchChange::Event(WatchEvent::Snapshot {
            entries: vec![RegisterEntry {
                key: "registry".into(),
                revision: Revision(1),
                value: vec![],
            }],
            revision: Revision(2),
        }))
    }

    fn put(key: &str, revision: u64) -> Update {
        put_value(key, revision, b"")
    }

    fn put_value(key: &str, revision: u64, value: &[u8]) -> Update {
        Ok(NatsRegisterWatchChange::Event(WatchEvent::Update(
            RegisterUpdate::Put(RegisterEntry {
                key: key.into(),
                revision: Revision(revision),
                value: value.to_vec(),
            }),
        )))
    }

    fn delete(key: &str, revision: u64) -> Update {
        Ok(NatsRegisterWatchChange::Event(WatchEvent::Update(
            RegisterUpdate::Delete(Tombstone {
                key: key.into(),
                revision: Revision(revision),
            }),
        )))
    }

    async fn watch(
        changes: Arc<Changes>,
    ) -> (
        mpsc::UnboundedSender<Update>,
        tokio::task::JoinHandle<Result<(), String>>,
    ) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let updates = futures_util::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|update| (update, receiver))
        });
        let task = tokio::spawn(async move { consume(Box::pin(updates), &changes).await });
        sender.send(snapshot()).unwrap();
        tokio::task::yield_now().await;
        (sender, task)
    }

    fn notified(refresh: &Refresh) -> bool {
        refresh.changed.notified().now_or_never().is_some()
    }

    async fn waiting(refresh: Arc<Refresh>) -> tokio::task::JoinHandle<()> {
        let task = tokio::spawn(async move { refresh.wait().await });
        tokio::task::yield_now().await;
        task
    }

    async fn advance(seconds: u64) {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::task::yield_now().await;
    }

    #[tokio::test(start_paused = true)]
    async fn entorhinal_watch_snapshot_and_live_keys_wake_only_their_own_refresh() {
        let changes = Arc::new(Changes::default());
        let (sender, task) = watch(Arc::clone(&changes)).await;
        assert!(notified(&changes.registry));
        assert!(notified(&changes.profile));
        assert!(!notified(&changes.registry));
        assert!(!notified(&changes.profile));

        sender.send(delete("profile", 2)).unwrap();
        sender.send(put("agents", 3)).unwrap();
        tokio::task::yield_now().await;
        assert!(!notified(&changes.registry));
        assert!(!notified(&changes.profile));
        assert!(!*changes.registry.live.borrow());
        assert!(!*changes.profile.live.borrow());

        sender.send(put("registry", 4)).unwrap();
        tokio::task::yield_now().await;
        assert!(notified(&changes.registry));
        assert!(!notified(&changes.profile));
        assert!(*changes.registry.live.borrow());
        assert!(!*changes.profile.live.borrow());

        sender.send(delete("profile", 5)).unwrap();
        tokio::task::yield_now().await;
        assert!(notified(&changes.profile));
        assert!(!notified(&changes.registry));
        assert!(*changes.profile.live.borrow());
        drop(sender);
        task.await.unwrap().unwrap();
        assert!(!*changes.registry.live.borrow());
        assert!(!*changes.profile.live.borrow());
    }

    #[tokio::test(start_paused = true)]
    async fn project_removal_marker_wakes_its_own_refresh_at_start_and_on_change() {
        let changes = Arc::new(Changes::default());
        let (sender, task) = watch(Arc::clone(&changes)).await;
        // The snapshot wakes the reader so it reads receipts recorded while offline.
        assert!(notified(&changes.project_removal));
        sender.send(put("registry", 3)).unwrap();
        tokio::task::yield_now().await;
        assert!(!notified(&changes.project_removal));
        sender
            .send(put_value(
                "project.removal",
                4,
                br#"{"generation":1,"incarnation":"project-removal-fixture"}"#,
            ))
            .unwrap();
        tokio::task::yield_now().await;
        assert!(notified(&changes.project_removal));
        assert!(*changes.project_removal.live.borrow());
        drop(sender);
        task.await.unwrap().unwrap();
        assert!(!*changes.project_removal.live.borrow());
    }

    #[tokio::test(start_paused = true)]
    async fn fleet_status_agent_waiting_key_wakes_on_snapshot_and_new_updates() {
        let changes = Arc::new(Changes::default());
        let waiting = changes.agent_waiting();
        let (sender, task) = watch(Arc::clone(&changes)).await;
        assert!(waiting.notified().now_or_never().is_some());

        sender.send(delete("agent.waiting", 2)).unwrap();
        sender.send(put("agents", 3)).unwrap();
        tokio::task::yield_now().await;
        assert!(waiting.notified().now_or_never().is_none());

        for (revision, generation) in [(4, 2), (5, 3), (6, 4)] {
            let marker = serde_json::json!({"generation":generation, "incarnation":"acceptance"});
            sender
                .send(put_value(
                    "agent.waiting",
                    revision,
                    marker.to_string().as_bytes(),
                ))
                .unwrap();
            tokio::task::yield_now().await;
            assert!(waiting.notified().now_or_never().is_some());
        }
        drop(sender);
        task.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn entorhinal_watch_each_loop_keeps_five_seconds_until_its_own_live_change() {
        let changes = Changes::default();
        changes.established(&[]);
        assert!(notified(&changes.registry));
        assert!(notified(&changes.profile));
        let registry = waiting(changes.registry()).await;
        let profile = waiting(changes.profile()).await;
        advance(4).await;
        assert!(!registry.is_finished());
        assert!(!profile.is_finished());
        advance(1).await;
        registry.await.unwrap();
        profile.await.unwrap();

        changes.observe("registry", None);
        assert!(notified(&changes.registry));
        let registry = waiting(changes.registry()).await;
        let profile = waiting(changes.profile()).await;
        advance(5).await;
        assert!(!registry.is_finished());
        profile.await.unwrap();
        advance(294).await;
        assert!(!registry.is_finished());
        advance(1).await;
        registry.await.unwrap();

        changes.observe("profile", None);
        assert!(notified(&changes.profile));
        let profile = waiting(changes.profile()).await;
        advance(299).await;
        assert!(!profile.is_finished());
        advance(1).await;
        profile.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn entorhinal_watch_loss_interrupts_backstops_and_reconnect_rereads_once() {
        let changes = Arc::new(Changes::default());
        let (sender, task) = watch(Arc::clone(&changes)).await;
        assert!(notified(&changes.registry));
        assert!(notified(&changes.profile));
        changes.observe("registry", None);
        changes.observe("profile", None);
        assert!(notified(&changes.registry));
        assert!(notified(&changes.profile));
        let registry = waiting(changes.registry()).await;
        let profile = waiting(changes.profile()).await;
        advance(20).await;
        assert!(!registry.is_finished());
        assert!(!profile.is_finished());

        sender.send(Err("watch lost")).unwrap();
        assert_eq!(task.await.unwrap(), Err("watch lost".into()));
        tokio::task::yield_now().await;
        advance(4).await;
        assert!(!registry.is_finished());
        assert!(!profile.is_finished());
        // Failed reconnect attempts must not keep resetting the five-second tick.
        changes.lost();
        advance(1).await;
        registry.await.unwrap();
        profile.await.unwrap();

        let (sender, task) = watch(Arc::clone(&changes)).await;
        assert!(notified(&changes.registry));
        assert!(notified(&changes.profile));
        assert!(!notified(&changes.registry));
        assert!(!notified(&changes.profile));
        sender.send(put("agents", 3)).unwrap();
        tokio::task::yield_now().await;
        assert!(!notified(&changes.registry));
        assert!(!notified(&changes.profile));
        let registry = waiting(changes.registry()).await;
        let profile = waiting(changes.profile()).await;
        advance(5).await;
        registry.await.unwrap();
        profile.await.unwrap();
        drop(sender);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn entorhinal_watch_connection_teardown_restores_both_fallbacks() {
        let changes = Arc::new(Changes::default());
        changes.observe("registry", None);
        changes.observe("profile", None);
        let task = WatchTask {
            task: tokio::spawn(std::future::pending()),
            changes: Arc::clone(&changes),
        };
        drop(task);
        assert!(!*changes.registry.live.borrow());
        assert!(!*changes.profile.live.borrow());
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_markers_wake_staging_and_display_independently() {
        let changes = Changes::default();
        let staging = changes.catalog_install();
        let display = changes.catalog_installed();

        changes.established(&[]);
        assert!(notified(&staging));
        assert!(notified(&display));

        changes.observe("catalog.install", Some(b"1"));
        assert!(notified(&display));
        assert!(notified(&staging));
        changes.observe("catalog.install", Some(b"1"));
        assert!(!notified(&staging));
        assert!(!notified(&display));

        changes.observe("catalog.status", Some(b"1"));
        assert!(notified(&staging));
        assert!(notified(&display));
        assert!(*staging.live.borrow());
        assert!(*display.live.borrow());
        changes.lost();
        assert!(!*display.live.borrow());
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_install_one_live_marker_triggers_exactly_one_read() {
        use crate::catalog_blob::{BlobCache, CatalogWire};
        use crate::catalog_consumer::CatalogConsumer;
        use crate::catalog_generation::CatalogRefusal;
        use crate::catalog_install::INSTALL_GENERATION_OP;
        use prefrontal_test_support::ScratchDir;
        use serde_json::{json, Value};
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct Wire(AtomicUsize);

        #[async_trait::async_trait]
        impl CatalogWire for Wire {
            async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
                assert_eq!(method, INSTALL_GENERATION_OP);
                assert_eq!(params, json!({}));
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(br#"{"result":{"generation":4,"locked":[],"active":null,"ready":[]}}"#.to_vec())
            }
        }

        let changes = Arc::new(Changes::default());
        let wake = changes.catalog_install();
        let root = ScratchDir::new("catalog-install-watch");
        let wire = Arc::new(Wire::default());
        let consumer =
            CatalogConsumer::new(wire.clone(), BlobCache::new(root.path().join("blobs")));
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "catalog-install-watch",
                root.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        consumer.attach_install_store(Arc::clone(&store));
        let mut selections = consumer.install_selection_changes();
        let follower = tokio::spawn(async move { consumer.follow_install_roles(&wake).await });
        let reads = || wire.0.load(Ordering::SeqCst);
        tokio::task::yield_now().await;
        assert_eq!(reads(), 1, "startup reads even before the watch opens");
        selections.mark_unchanged();
        let (writers, projection) = (
            store.writer_access_call_count(),
            store.catalog_projection_version(),
        );

        let (sender, watch_task) = watch(changes.clone()).await;
        tokio::task::yield_now().await;
        assert_eq!(reads(), 2, "the snapshot closes the watch startup gap");
        assert!(!*changes.catalog_install.live.borrow());
        for expected in 3..=14 {
            advance(5).await;
            tokio::task::yield_now().await;
            assert_eq!(reads(), expected, "one read per poll without a live marker");
        }
        assert_eq!(store.writer_access_call_count(), writers);
        assert_eq!(store.catalog_projection_version(), projection);
        assert!(!selections.has_changed().unwrap());

        let baseline = reads();
        sender.send(put("profile", 3)).unwrap();
        sender.send(delete("catalog.install", 2)).unwrap();
        tokio::task::yield_now().await;
        assert_eq!(reads(), baseline);
        sender
            .send(put_value(
                "catalog.install",
                4,
                br#"{"generation":4,"incarnation":"a"}"#,
            ))
            .unwrap();
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        assert_eq!(reads(), baseline + 1);
        assert!(*changes.catalog_install.live.borrow());

        for (revision, key, value, total) in [
            (
                5,
                "catalog.install",
                r#"{"generation":4,"incarnation":"a"}"#,
                1,
            ),
            (
                6,
                "catalog.install",
                r#"{"generation":4,"incarnation":"b"}"#,
                2,
            ),
            (7, "catalog.status", r#"{"generation":2}"#, 3),
            (8, "catalog.status", r#"{"generation":3}"#, 4),
            (9, "catalog.status", r#"{ "generation": 3 }"#, 4),
            (10, "catalog.status", r#"{"generation":1}"#, 5),
            (11, "catalog.status", r#"{"generation":1}"#, 5),
        ] {
            sender
                .send(put_value(key, revision, value.as_bytes()))
                .unwrap();
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            assert_eq!(
                reads(),
                baseline + total,
                "marker {key} at revision {revision}"
            );
        }

        follower.abort();
        assert!(follower.await.unwrap_err().is_cancelled());
        drop(sender);
        watch_task.await.unwrap().unwrap();
    }
}
