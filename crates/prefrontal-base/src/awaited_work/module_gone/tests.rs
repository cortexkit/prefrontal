use std::path::PathBuf;

use cortexkit_role_agent_orchestrator::params::{OpenParams, SyncParams};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;
use tokio::sync::{mpsc, oneshot};

use super::*;

const MODULE: &str = "aft";
const SCOPE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NOW: i64 = 10_000;

struct Rig {
    _scratch: ScratchDir,
    path: PathBuf,
}

impl Rig {
    fn new() -> Self {
        let scratch = ScratchDir::new("awaited-work-module-gone");
        let path = scratch.join("store.sqlite");
        Self {
            _scratch: scratch,
            path,
        }
    }

    fn boot(&self) -> Arc<AlfonsoCoreStore> {
        Arc::new(
            open_migrated_for_tests(&dev_descriptor("prefrontal", self.path.to_string_lossy()))
                .unwrap(),
        )
    }

    fn work(&self, module: &str, key: &str) -> (String, Option<i64>) {
        rusqlite::Connection::open(&self.path).unwrap().query_row(
            "SELECT state, ended_at_ms FROM awaited_work WHERE module_id = ?1 AND work_key = ?2",
            (module, key),
            |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap()
    }
}

fn sync(store: &AlfonsoCoreStore, module: &str, keys: &[&str]) {
    let request: SyncParams =
        serde_json::from_value(json!({"instance":"one","open":keys})).unwrap();
    let reply = store
        .sync_awaited_work(module, &request, NOW)
        .unwrap()
        .unwrap();
    assert!(reply.lost.is_empty() && reply.unknown.is_empty());
}

fn open(store: &AlfonsoCoreStore, module: &str, key: &str) {
    let request: OpenParams =
        serde_json::from_value(json!({"instance":"one","key":key,"label":key})).unwrap();
    store
        .open_awaited_work(module, Some(SCOPE), &request, NOW)
        .unwrap()
        .unwrap();
}

fn seed_head(store: &AlfonsoCoreStore) {
    store
        .register_inbox_test_head("head", "opencode", "session")
        .unwrap();
    store
        .work_status_test_insert_head_scope(SCOPE, 1, "head", "session")
        .unwrap();
}

fn refusal(code: &str, detail: Option<serde_json::Value>) -> Verdict {
    let mut body = ErrorBody::new(code, "fake daemon route refusal");
    body.detail = detail;
    refusal_verdict(&body)
}

struct Monitor {
    catalog: watch::Sender<u64>,
    probe: mpsc::UnboundedReceiver<(String, oneshot::Sender<Verdict>)>,
    _watch: ModuleWatch,
}

impl Monitor {
    fn start(store: Arc<AlfonsoCoreStore>) -> Self {
        let (catalog, changes) = watch::channel(0);
        let (send, probe) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            follow_changes(&store, changes, |module| {
                let (reply, result) = oneshot::channel();
                send.send((module, reply)).unwrap();
                async { result.await.unwrap() }
            })
            .await;
        });
        Self {
            catalog,
            probe,
            _watch: ModuleWatch(task),
        }
    }

    async fn probe(&mut self, module: &str) -> oneshot::Sender<Verdict> {
        let (target, reply) = timeout(Duration::from_secs(5), self.probe.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(target, module);
        reply
    }

    fn catalog_change(&self) {
        self.catalog.send_modify(|generation| *generation += 1);
    }
}

async fn until(mut condition: impl FnMut() -> bool) {
    timeout(Duration::from_secs(5), async {
        while !condition() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("awaited-work store state did not settle");
}

#[tokio::test]
async fn startup_loses_work_for_removed_module_and_skips_prefrontal() {
    let rig = Rig::new();
    let store = rig.boot();
    seed_head(&store);
    for module in [MODULE, "prefrontal"] {
        sync(&store, module, &[]);
        open(&store, module, "old");
    }
    drop(store);

    let store = rig.boot();
    let mut monitor = Monitor::start(store.clone());
    monitor
        .probe(MODULE)
        .await
        .send(refusal("unknown_module", None))
        .unwrap();
    until(|| rig.work(MODULE, "old").0 == "lost").await;
    assert_eq!(rig.work("prefrontal", "old"), ("open".into(), None));
    assert_eq!(store.awaited_work_pending_admissions().unwrap().len(), 1);
    assert!(store.awaited_work_modules_to_probe().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_changes_reprobe_kept_items_with_body_aware_refusals() {
    let rig = Rig::new();
    let store = rig.boot();
    seed_head(&store);
    sync(&store, MODULE, &[]);
    open(&store, MODULE, "old");
    let mut monitor = Monitor::start(store.clone());
    let mut probe = monitor.probe(MODULE).await;
    for verdict in [
        refusal("module_reloading", None),
        refusal("module_warming", None),
        refusal("target_unavailable", Some(json!({"expected_back": true}))),
        refusal("scope_required", None),
    ] {
        probe.send(verdict).unwrap();
        monitor.catalog_change();
        probe = monitor.probe(MODULE).await;
        assert_eq!(rig.work(MODULE, "old"), ("open".into(), None));
        assert!(store.awaited_work_pending_admissions().unwrap().is_empty());
    }
    probe
        .send(refusal(
            "target_unavailable",
            Some(json!({"expected_back": false})),
        ))
        .unwrap();
    until(|| rig.work(MODULE, "old").0 == "lost").await;
}

async fn open_racing_removal(next_verdict: Verdict) {
    let rig = Rig::new();
    let store = rig.boot();
    seed_head(&store);
    sync(&store, MODULE, &[]);
    open(&store, MODULE, "old");
    let mut monitor = Monitor::start(store.clone());
    monitor.probe(MODULE).await.send(Verdict::Keep).unwrap();
    monitor.catalog_change();
    let removal = monitor.probe(MODULE).await;
    // Both opens carry the same wall-clock stamp. The first verdict can only
    // end the one that had committed at the time of the probe.
    open(&store, MODULE, "late");
    removal.send(Verdict::Gone).unwrap();
    let fresh = monitor.probe(MODULE).await;
    assert_eq!(rig.work(MODULE, "old").0, "lost");
    assert_eq!(rig.work(MODULE, "late"), ("open".into(), None));
    assert_eq!(store.awaited_work_pending_admissions().unwrap().len(), 1);
    fresh.send(next_verdict).unwrap();

    let mut keys = vec!["old"];
    if next_verdict == Verdict::Gone {
        until(|| rig.work(MODULE, "late").0 == "lost").await;
        keys.insert(0, "late");
    } else {
        // Wait for the next sweep to prove the recovery verdict was processed.
        monitor.catalog_change();
        monitor.probe(MODULE).await.send(Verdict::Keep).unwrap();
        assert_eq!(rig.work(MODULE, "late"), ("open".into(), None));
    }

    for _ in 0..2 {
        super::super::delivery::admit_pending(&store, NOW).unwrap();
    }
    let db = rusqlite::Connection::open(&rig.path).unwrap();
    let mut stmt = db
        .prepare(
            "SELECT json_extract(source_json, '$.work_key') FROM inbox_item
         WHERE family = 'awaited_work_result' ORDER BY 1",
        )
        .unwrap();
    let notices: Vec<String> = stmt
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(notices, keys);
    assert!(store.awaited_work_pending_admissions().unwrap().is_empty());
}

#[tokio::test]
async fn open_after_removal_probe_is_lost_once_if_module_stays_gone() {
    open_racing_removal(Verdict::Gone).await;
}

#[tokio::test]
async fn open_after_removal_probe_stays_open_if_module_comes_back() {
    open_racing_removal(Verdict::Keep).await;
}

#[tokio::test]
async fn sync_after_probe_discards_gone_verdict_even_for_same_instance_and_timestamp() {
    let rig = Rig::new();
    let store = rig.boot();
    seed_head(&store);
    sync(&store, MODULE, &[]);
    open(&store, MODULE, "old");
    let mut monitor = Monitor::start(store.clone());
    let stale = monitor.probe(MODULE).await;
    sync(&store, MODULE, &["old"]);
    stale.send(Verdict::Gone).unwrap();
    let fresh = monitor.probe(MODULE).await;
    assert_eq!(rig.work(MODULE, "old"), ("open".into(), None));
    assert!(store.awaited_work_pending_admissions().unwrap().is_empty());
    fresh.send(Verdict::Gone).unwrap();
    until(|| rig.work(MODULE, "old").0 == "lost").await;
}

#[tokio::test]
async fn open_after_gone_verdict_commits_is_reprobed_by_ledger_notification() {
    let rig = Rig::new();
    let store = rig.boot();
    seed_head(&store);
    sync(&store, MODULE, &[]);
    open(&store, MODULE, "old");
    let mut monitor = Monitor::start(store.clone());
    monitor.probe(MODULE).await.send(Verdict::Gone).unwrap();
    until(|| rig.work(MODULE, "old").0 == "lost").await;

    open(&store, MODULE, "late");
    monitor.probe(MODULE).await.send(Verdict::Gone).unwrap();
    until(|| rig.work(MODULE, "late").0 == "lost").await;
    assert_eq!(store.awaited_work_pending_admissions().unwrap().len(), 2);
}
