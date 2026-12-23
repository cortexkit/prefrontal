//! Recorded destination samples captured through the serving handler.

use super::*;
use crate::desktop_operator_vectors::{bind, exchange};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use subc_client_rs::test_support::ModuleHarness;

const OP: &str = prefrontal_core_module::presence_delivery::OP;

#[tokio::test]
async fn presence_delivery_vectors_match_real_serving_handler() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    assert!(ManagerRuntime::handles(OP));
    assert!(manager_manifest_operations().iter().any(|op| {
        op.name == OP && op.kind == subc_protocol::manifest::ManagementOperationKind::Query
    }));
    for (kind, id, deliver, at) in [
        ("card", "card-desktop", "phone", 1000),
        ("card", "card-desktop", "desktop", 2000),
        ("card", "card-phone", "phone", 3000),
        ("card", "card-none", "none", 4000),
        ("ask", "card-desktop", "none", 5000),
        ("mention", "room_mention:rm_release:7", "phone", 6000),
    ] {
        state
            .store
            .record_presence_delivery(kind, id, "agent-head", deliver, at, None)
            .unwrap();
    }
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = bind(&mut module, 951, subc_protocol::Principal::Direct).await;
    let other = bind(
        &mut module,
        952,
        subc_protocol::Principal::Reserved {
            module_id: "basal".into(),
        },
    )
    .await;
    let route = json!({"principal":"direct", "harness":"ck-desktop", "session":"ckdesk-install", "scope":null});
    let mut files = BTreeMap::new();
    let cards = exchange(
        &mut module,
        desktop,
        &route,
        OP,
        json!({
            "kind":"card", "ids":["card-desktop","missing","card-phone","card-none","card-desktop"]
        }),
    )
    .await;
    assert_eq!(cards["frame"], "response", "{cards}");
    assert_eq!(
        cards["reply"]["result"],
        json!({"deliveries":[
            {"id":"card-desktop","deliver":"desktop","decided_at_ms":2000},
            {"id":"card-phone","deliver":"phone","decided_at_ms":3000},
            {"id":"card-none","deliver":"none","decided_at_ms":4000}
        ]})
    );
    files.insert("get-card.json", cards);
    for (kind, id, deliver, at) in [
        ("ask", "card-desktop", "none", 5000),
        ("mention", "room_mention:rm_release:7", "phone", 6000),
    ] {
        let sample = exchange(
            &mut module,
            desktop,
            &route,
            OP,
            json!({"kind":kind,"ids":[id,"missing"]}),
        )
        .await;
        assert_eq!(sample["frame"], "response", "{sample}");
        assert_eq!(
            sample["reply"]["result"],
            json!({"deliveries":[
                {"id":id,"deliver":deliver,"decided_at_ms":at}
            ]})
        );
        files.insert(
            if kind == "ask" {
                "get-ask.json"
            } else {
                "get-mention.json"
            },
            sample,
        );
    }
    let empty = exchange(
        &mut module,
        desktop,
        &route,
        OP,
        json!({"kind":"card","ids":[]}),
    )
    .await;
    assert_eq!(empty["reply"]["result"], json!({"deliveries":[]}));
    files.insert("get-empty.json", empty);

    let mut hundred: Vec<String> = (0..99).map(|n| format!("missing-{n}")).collect();
    hundred.push("card-desktop".into());
    let boundary = exchange(
        &mut module,
        desktop,
        &route,
        OP,
        json!({"kind":"card","ids":hundred}),
    )
    .await;
    assert_eq!(boundary["frame"], "response", "{boundary}");
    assert_eq!(
        boundary["reply"]["result"]["deliveries"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    hundred.push("one-too-many".into());
    let too_many = exchange(
        &mut module,
        desktop,
        &route,
        OP,
        json!({"kind":"card","ids":hundred}),
    )
    .await;
    assert_eq!(too_many["frame"], "error", "{too_many}");
    assert_eq!(too_many["reply"]["code"], "invalid_request");
    files.insert("refused-too-many-ids.json", too_many);

    let refused = exchange(&mut module, other,
        &json!({"principal":"reserved:basal","harness":"ck-desktop","session":"ckdesk-install","scope":null}),
        OP, json!({"kind":"card","ids":["card-desktop"]})).await;
    assert_eq!(refused["frame"], "error", "{refused}");
    assert_eq!(refused["reply"]["code"], "operator_route_required");
    files.insert("refused-non-operator.json", refused);

    for params in [
        json!({"kind":"other","ids":[]}),
        json!({"kind":"card","ids":[1]}),
    ] {
        let refused = exchange(&mut module, desktop, &route, OP, params).await;
        assert_eq!(refused["frame"], "error", "{refused}");
        assert_eq!(refused["reply"]["code"], "invalid_request");
    }
    // Holding every reader proves the lookup uses the read pool, not the writer.
    let readers = state.store.exhaust_read_pool_for_test();
    let busy = exchange(
        &mut module,
        desktop,
        &route,
        OP,
        json!({"kind":"card","ids":["card-desktop"]}),
    )
    .await;
    assert_eq!(busy["frame"], "error", "{busy}");
    assert_eq!(busy["reply"]["code"], "store_busy");
    drop(readers);
    module.shutdown().await;
    write_or_compare(files);
}

fn write_or_compare(files: BTreeMap<&str, Value>) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/presence-delivery-v1");
    let update = std::env::var_os("UPDATE_PRESENCE_DELIVERY_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in files {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes();
        if update {
            std::fs::write(dir.join(name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(dir.join(name)).unwrap_or_default(),
            bytes,
            "served sample drifted: {name}; regenerate with UPDATE_PRESENCE_DELIVERY_VECTORS=1"
        );
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if update {
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap_or_default(),
        sums
    );
}
