use crate::diagnostics_writes::parameters;
use crate::diagnostics_writes::writes_census;
use std::sync::Arc;
#[tokio::test]
async fn store_labelled_keeps_large_handlers_off_executor_stack() {
    use prefrontal_core::write_ledger::{current_store_label, store_labelled};

    let payload = [7_u8; 64 * 1024];
    let future = async move {
        tokio::task::yield_now().await;
        assert_eq!(current_store_label().as_deref(), Some("large-handler"));
        std::hint::black_box(payload)[0]
    };
    let input_size = std::mem::size_of_val(&future);
    let scoped = store_labelled("large-handler", future);
    let scoped_size = std::mem::size_of_val(&scoped);
    // The scope holds a task-local string and a pointer, independent of the
    // handler's size. Keeping the handler inline overflowed daemon workers.
    assert!(
        scoped_size <= 128,
        "label scope retained a large handler inline: input={input_size}, scoped={scoped_size}"
    );
    assert_eq!(scoped.await, 7);
    assert_eq!(current_store_label(), None);
}

#[tokio::test]
async fn store_labels_are_task_local_and_blocking_scopes_are_explicit() {
    use prefrontal_core::write_ledger::{
        current_store_label, replace_store_label, store_labelled, with_store_label,
    };
    let observe = |label: &'static str| {
        store_labelled(label, async move {
            tokio::task::yield_now().await;
            assert_eq!(current_store_label().as_deref(), Some(label));
            with_store_label("nested", || {
                assert_eq!(current_store_label().as_deref(), Some("nested"));
                assert_eq!(
                    replace_store_label("nested.phase").as_deref(),
                    Some("nested")
                );
                assert_eq!(current_store_label().as_deref(), Some("nested.phase"));
            });
            assert_eq!(current_store_label().as_deref(), Some(label));
            let previous = replace_store_label(format!("{label}.phase")).unwrap();
            tokio::task::yield_now().await;
            assert_eq!(current_store_label(), Some(format!("{label}.phase")));
            replace_store_label(previous);
            tokio::task::spawn_blocking(move || {
                assert_eq!(current_store_label(), None);
                with_store_label(label, || {
                    assert_eq!(current_store_label().as_deref(), Some(label))
                });
            })
            .await
            .unwrap();
        })
    };
    tokio::join!(observe("first"), observe("second"));
    assert_eq!(replace_store_label("outside"), None);
    assert_eq!(current_store_label(), None);
}
#[tokio::test]
async fn writes_census_returns_scoped_pending_credits() {
    let scratch = prefrontal_test_support::ScratchDir::new("census-op");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "census-op",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch),
    );
    let counter = prefrontal_core::write_ledger::register(
        prefrontal_core::write_ledger::Domain::Logs,
        "census-project",
    );
    counter.credit(17, 31);
    counter.credit_read(8192);
    let reply = writes_census(
        store,
        serde_json::json!({"window_minutes": 10, "scope_id": "census-project"}),
    )
    .await
    .unwrap();
    assert_eq!(reply["rows"][0]["domain"], "logs");
    assert_eq!(reply["rows"][0]["scope_id"], "census-project");
    assert_eq!(reply["rows"][0]["logical_bytes"], 17);
    assert_eq!(reply["rows"][0]["physical_bytes"], 31);
    assert_eq!(reply["rows"][0]["read_bytes"], 8192);
    assert_eq!(reply["pending_rows"][0]["read_bytes"], 8192);
    assert!(reply["window_semantics"]
        .as_str()
        .unwrap()
        .contains("NOT event-time windowed"));
    assert!(reply.get("unattributed_physical_bytes").is_some());
}
#[test]
fn census_parameters_and_registration() {
    assert!(crate::manager_runtime::ManagerRuntime::handles(
        "diagnostics.writes_census"
    ));
    assert!(parameters(&serde_json::json!({})).is_ok());
    for params in [
        serde_json::json!({"window_minutes":0}),
        serde_json::json!({"window_minutes":10081}),
        serde_json::json!({"scope_id":""}),
        serde_json::json!({"live_seconds":61}),
    ] {
        assert!(parameters(&params).is_err());
    }
}
