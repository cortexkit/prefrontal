use crate::bus::entorhinal_changes::watch_fixture::*;
use crate::bus::entorhinal_changes::Changes;
use std::sync::Arc;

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
    let consumer = CatalogConsumer::new(wire.clone(), BlobCache::new(root.path().join("blobs")));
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
