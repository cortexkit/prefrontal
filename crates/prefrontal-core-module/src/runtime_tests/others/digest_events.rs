use crate::digest_events::dispatch;
use crate::digest_events::OP;
use crate::digest_events::REFUSED;
use prefrontal_core_store::digest_events::EVENT_NAME;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;
use serde_json::Value;
use sha2::{Digest, Sha256};
use subc_protocol::scope::ScopeStamp;
use subc_protocol::Principal;

fn setup() -> (prefrontal_core_store::ScratchDir, AlfonsoCoreStore) {
    let dir = prefrontal_core_store::ScratchDir::new("events-get");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "events-get",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
    let body = r#"{"agent_id":"agent_digest","delivered_at":200,"flow_id":"flow_a","idempotency_key":"run:2"}"#;
    let conn = rusqlite::Connection::open(dir.join("store.sqlite")).unwrap();
    conn.execute(
        "INSERT INTO digest_delivered_event(event_key,flow_id,body_json,digest,created_at,published_at)
             VALUES(?1,'flow_a',?2,?3,200,250)",
        rusqlite::params!["c".repeat(64), body, format!("{:x}", Sha256::digest(body.as_bytes()))],
    ).unwrap();
    (dir, store)
}
fn basal() -> Principal {
    Principal::Reserved {
        module_id: "basal".into(),
    }
}
fn scope(flow: &str) -> ScopeStamp {
    serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
        "ref":"0123456789abcdef0123456789abcdef", "scope_epoch":1,
        "kind":"head", "attributes":{"flow_id":flow}, "owner_authorized":true,
    }))
    .unwrap()
}
fn request() -> Value {
    json!({"event_key":"c".repeat(64),"event_name":EVENT_NAME})
}

#[test]
fn events_get_only_named_flow_can_read() {
    let (_dir, store) = setup();
    let result = dispatch(&store, Some(&basal()), Some(&scope("flow_a")), request()).unwrap();
    assert_eq!(result["body"]["flow_id"], "flow_a");
    assert_eq!(
        dispatch(
            &store,
            Some(&basal()),
            Some(&scope("other_flow")),
            request()
        )
        .unwrap_err()
        .code,
        REFUSED
    );
    let mut spoof = request();
    spoof["flow_id"] = json!("flow_a");
    assert!(dispatch(&store, Some(&basal()), Some(&scope("other_flow")), spoof).is_err());
}

#[test]
fn events_get_non_basal_and_missing_scope_are_refused() {
    let (_dir, store) = setup();
    for principal in [
        None,
        Some(Principal::Direct),
        Some(Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        }),
    ] {
        assert_eq!(
            dispatch(
                &store,
                principal.as_ref(),
                Some(&scope("flow_a")),
                request()
            )
            .unwrap_err()
            .code,
            REFUSED
        );
        assert_eq!(
            crate::carrier_ops::check(
                principal.as_ref(),
                Some(&scope("flow_a")),
                &[],
                OP,
                &request()
            )
            .unwrap_err()
            .code,
            REFUSED
        );
    }
    assert_eq!(
        dispatch(&store, Some(&basal()), None, request())
            .unwrap_err()
            .code,
        REFUSED
    );
}

#[test]
fn events_get_returns_stored_body_digest_and_publication_time() {
    let (_dir, store) = setup();
    let result = dispatch(&store, Some(&basal()), Some(&scope("flow_a")), request()).unwrap();
    assert_eq!(result["event_key"], "c".repeat(64));
    assert_eq!(result["event_name"], EVENT_NAME);
    assert_eq!(result["published_at"], 250);
    let stored_bytes = br#"{"agent_id":"agent_digest","delivered_at":200,"flow_id":"flow_a","idempotency_key":"run:2"}"#;
    assert_eq!(
        result["body"],
        serde_json::from_slice::<Value>(stored_bytes).unwrap()
    );
    assert_eq!(
        result["digest"],
        format!("{:x}", Sha256::digest(stored_bytes))
    );
    assert!(crate::manager_runtime::ManagerRuntime::handles(OP));
    crate::carrier_ops::check(Some(&basal()), Some(&scope("flow_a")), &[], OP, &request()).unwrap();
}
