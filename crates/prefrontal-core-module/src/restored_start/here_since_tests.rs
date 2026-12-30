use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::json;
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::Principal;

use super::{
    kept_sessions::tests::{bind, seed},
    HERE_SINCE,
};
use crate::{
    bind_identity_tests::initialized_handler_with_store, desktop_operator_vectors::exchange,
};

#[tokio::test]
async fn restore_here_since_reads_live_sessions_at_or_after_the_cut() {
    let data = prefrontal_test_support::ScratchDir::new("restore-here-since");
    let path = data.join("store.db");
    let (handler, _) = initialized_handler_with_store(
        |_| {
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "restore-here-since",
                path.to_string_lossy(),
            ))
        },
        |_| {},
    );
    seed(
        &path,
        &[
            ("qs_first", "chat-first", Some("First"), 10, 0),
            ("qs_second", "chat-second", None, 20, 0),
            ("qs_deleted", "chat-deleted", Some("Deleting"), 30, 1),
        ],
    );
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let direct = bind(&mut module, 1300, Principal::Direct).await;
    let route = json!({"principal":"direct","surface":"management"});
    for (since_ms, rows) in [
        (
            0,
            json!([{"what":"quick_sessions","count":2,"ids":["qs_first","qs_second"],"names":["First",""]}]),
        ),
        (
            20,
            json!([{"what":"quick_sessions","count":1,"ids":["qs_second"],"names":[""]}]),
        ),
        (21, json!([])),
    ] {
        let reply = exchange(
            &mut module,
            direct,
            &route,
            HERE_SINCE,
            json!({"since_ms": since_ms}),
        )
        .await;
        assert_eq!(
            reply["reply"]["result"],
            json!({"here_now": rows}),
            "{reply:?}"
        );
        let rows_at_path = prefrontal_core_module::restore::here_since(data.path(), since_ms)
            .unwrap()
            .rows();
        assert_eq!(
            serde_json::to_vec(&reply["reply"]["result"]["here_now"]).unwrap(),
            serde_json::to_vec(&json!(rows_at_path)).unwrap(),
        );
    }
    for params in [json!({}), json!({"since_ms":0.5}), json!({"since_ms":-1})] {
        let reply = exchange(&mut module, direct, &route, HERE_SINCE, params).await;
        assert_eq!(reply["reply"]["code"], "invalid_params", "{reply:?}");
    }

    seed(&path, &[("qs_unknown", "chat-unknown", None, 0, 0)]);
    let reply = exchange(
        &mut module,
        direct,
        &route,
        HERE_SINCE,
        json!({"since_ms": u64::MAX}),
    )
    .await;
    assert_eq!(
        reply["reply"]["result"]["here_now"][0]["ids"],
        json!(["qs_unknown"])
    );

    static DENIED: AtomicUsize = AtomicUsize::new(0);
    handler
        .state()
        .unwrap()
        .store
        .deny_sql_table_read_in_readers("quick_sessions", &DENIED);
    let reply = exchange(
        &mut module,
        direct,
        &route,
        HERE_SINCE,
        json!({"since_ms":0}),
    )
    .await;
    assert_eq!(
        reply["reply"]["result"],
        json!({"here_now": [{"what":"unreadable"}]}),
        "{reply:?}"
    );
    assert!(DENIED.load(Ordering::Relaxed) > 0);
    module.shutdown().await;
}
