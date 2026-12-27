use super::*;
use crate::catalog_blob::BlobCache;
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicU64, Ordering},
};

enum Reply {
    Value(Value),
    Unknown,
    Slow,
}

#[derive(Default)]
struct Wire {
    steps: Mutex<VecDeque<(Option<&'static str>, Reply)>>,
    epoch: AtomicU64,
}

#[async_trait::async_trait]
impl CatalogWire for Wire {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
        assert_eq!(method, OP);
        let (after, reply) = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected available request");
        let mut expected = json!({"kinds":["skill","flow"], "limit":200});
        if let Some(after) = after {
            expected["after"] = json!(after);
        }
        assert_eq!(params, expected);
        match reply {
            Reply::Value(value) => Ok(serde_json::to_vec(&json!({"result":value})).unwrap()),
            Reply::Unknown => Err(CatalogRefusal::named("unknown_method", Value::Null)),
            Reply::Slow => std::future::pending().await,
        }
    }

    fn connection_epoch(&self) -> u64 {
        self.epoch.load(Ordering::Relaxed)
    }
}

fn consumer(
    steps: impl IntoIterator<Item = (Option<&'static str>, Reply)>,
) -> (CatalogConsumer, Arc<Wire>) {
    let wire = Arc::new(Wire {
        steps: Mutex::new(steps.into_iter().collect()),
        ..Wire::default()
    });
    let blobs =
        BlobCache::new(prefrontal_test_support::scratch_root().join("unused-available-blobs"));
    (CatalogConsumer::new(wire.clone(), blobs), wire)
}

fn page(revision: char, packages: Vec<Value>, next: Option<&str>) -> Reply {
    let mut page = json!({"ready":true, "revision":revision.to_string().repeat(64), "read_at_ms":1,
        "packages":packages, "extra":{"ignored":true}});
    if let Some(next) = next {
        page["next"] = json!(next);
    }
    Reply::Value(page)
}

fn row(name: &str, kind: &str, installed: bool) -> Value {
    json!({"name":name, "kind":kind, "installed":installed,
        "version":"1.0.0", "summary":"Description", "publisher":"@example",
        "first_party":false, "extra":{"ignored":true}})
}

fn ready(result: Availability) -> Arc<Packages> {
    let Availability::Ready(packages) = result else {
        panic!("expected a snapshot: {result:?}")
    };
    packages
}

#[tokio::test]
async fn revision_change_restarts_and_does_not_mix_rows_from_either_failed_page() {
    let first = row("@example/a", "skill", false);
    let wrong = row("@example/b", "skill", false);
    let latest = row("@example/c", "flow", false);
    let mut no_publisher = row("@example/d", "skill", false);
    no_publisher["publisher"] = json!({"scope":"@example"});
    let (catalog, wire) = consumer([
        (None, page('a', vec![first], Some("@example/a"))),
        (Some("@example/a"), page('b', vec![wrong], None)),
        (
            None,
            page(
                'b',
                vec![
                    latest,
                    Value::Null,
                    row("@example/persona", "persona", false),
                ],
                Some("@example/c"),
            ),
        ),
        (
            Some("@example/c"),
            page(
                'b',
                vec![no_publisher, row("@example/installed", "skill", true)],
                None,
            ),
        ),
    ]);
    let packages = ready(catalog.read_available().await);
    assert_eq!(
        packages.keys().collect::<Vec<_>>(),
        &["@example/c", "@example/d"]
    );
    assert_eq!(
        packages["@example/c"].publisher.as_deref(),
        Some("@example")
    );
    assert!(packages["@example/d"].publisher.is_none());
    assert!(Arc::ptr_eq(
        &packages,
        &ready(catalog.read_available().await)
    ));
    assert!(wire.steps.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unknown_operation_is_silent_and_suppressed_until_the_next_connection() {
    let (catalog, wire) = consumer([
        (None, Reply::Unknown),
        (
            None,
            Reply::Value(json!({"ready":false,"packages":[],"unknown":true})),
        ),
    ]);
    assert!(matches!(
        catalog.read_available().await,
        Availability::Unsupported
    ));
    assert!(matches!(
        catalog.read_available().await,
        Availability::Unsupported
    ));
    assert_eq!(wire.steps.lock().unwrap().len(), 1);
    wire.epoch.store(1, Ordering::Relaxed);
    assert!(matches!(
        catalog.read_available().await,
        Availability::Unavailable
    ));
    assert!(wire.steps.lock().unwrap().is_empty());
    assert!(catalog.available_snapshot().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_slow_read_is_single_flight_and_uses_the_old_snapshot_after_one_second() {
    let (catalog, wire) = consumer([
        (
            None,
            page('a', vec![row("@example/skill", "skill", false)], None),
        ),
        (None, Reply::Slow),
    ]);
    let original = ready(catalog.read_available().await);
    tokio::time::advance(MAX_AGE).await;
    let start = Instant::now();
    let (first, second) = tokio::join!(catalog.read_available(), catalog.read_available());
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    assert!(Arc::ptr_eq(&original, &ready(first)));
    assert!(Arc::ptr_eq(&original, &ready(second)));
    assert!(wire.steps.lock().unwrap().is_empty());
}
