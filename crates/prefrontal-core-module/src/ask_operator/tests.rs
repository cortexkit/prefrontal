use std::collections::BTreeMap;
use std::path::Path;

use prefrontal_core::ask::store::AskStore;
use sha2::{Digest, Sha256};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::Principal;

use super::*;
use crate::desktop_operator_vectors::{bind, exchange};
use crate::{RouteBindRequest, RouteHandle, RouteTarget};

const ASK: &str = "ask-keep-example";
const PARENT_ASK: &str = "ask-keep-parent";

#[tokio::test]
async fn ask_keep_for_later_vectors_match_real_handler() {
    let (handler, _root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    for (id, recipient) in [(ASK, "user"), (PARENT_ASK, "parent_session")] {
        state
            .store
            .record(
                &serde_json::from_value(json!({
                    "requestID": id, "recipientKind": recipient, "askerSessionID": "ses_head",
                    "parentSessionID": (recipient == "parent_session").then_some("ses_parent"),
                    "question": "Which name should the settings screen use?", "askedAt": 1000,
                }))
                .unwrap(),
            )
            .unwrap();
    }
    let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
    let route = bind(&mut module, 121, Principal::Direct).await;
    let label = json!({"harness":"ck-desktop", "principal":"direct", "session":"ckdesk-install", "scope":null});

    let untrusted = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(122, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("ck-desktop", "ckdesk-install"),
            )
            .with_principal(Principal::Direct),
        )
        .await;
    let refused = exchange(
        &mut module,
        untrusted,
        &label,
        KEEP_FOR_LATER,
        json!({"id":ASK, "callerOperatorAuthenticated":true}),
    )
    .await;
    assert_eq!(
        refused["reply"]["code"], "operator_route_required",
        "{refused}"
    );
    let too_long = exchange(
        &mut module,
        route,
        &label,
        KEEP_FOR_LATER,
        json!({"id":ASK, "note":"é".repeat(201)}),
    )
    .await;
    assert_eq!(too_long["reply"]["code"], "invalid_params", "{too_long}");
    let max = exchange(
        &mut module,
        route,
        &label,
        KEEP_FOR_LATER,
        json!({"id":ASK, "note":"é".repeat(200)}),
    )
    .await;
    assert_eq!(
        max["reply"]["result"]["kept_for_later"]["note"],
        "é".repeat(200)
    );

    let from = now_ms() as i64;
    let mut files = BTreeMap::new();
    for (name, method, params) in [
        (
            "keep-with-note.json",
            KEEP_FOR_LATER,
            json!({"id":ASK,"note":"Waits on the pricing decision."}),
        ),
        ("get-kept.json", "ask.get", json!({"requestID":ASK})),
        ("pending-kept.json", "ask.list_pending_for_user", json!({})),
        ("keep-without-note.json", KEEP_FOR_LATER, json!({"id":ASK})),
        ("clear.json", KEEP_FOR_LATER, json!({"id":ASK,"note":null})),
        (
            "refused-not-user.json",
            KEEP_FOR_LATER,
            json!({"id":PARENT_ASK}),
        ),
    ] {
        files.insert(
            name,
            exchange(&mut module, route, &label, method, params).await,
        );
    }
    let mark = |name| &files[name]["reply"]["result"]["kept_for_later"];
    assert_eq!(
        mark("keep-with-note.json")["note"],
        "Waits on the pricing decision."
    );
    assert!(mark("keep-with-note.json")["at_ms"].as_i64().unwrap() >= from);
    assert_eq!(mark("get-kept.json"), mark("keep-with-note.json"));
    assert_eq!(
        files["pending-kept.json"]["reply"]["result"][0]["kept_for_later"],
        *mark("get-kept.json")
    );
    assert!(mark("keep-without-note.json")
        .as_object()
        .unwrap()
        .get("note")
        .is_none());
    assert!(
        files["clear.json"]["reply"]["result"].as_object().unwrap()["kept_for_later"].is_null()
    );
    assert_eq!(
        files["refused-not-user.json"]["reply"]["code"],
        "ask_not_user_ask"
    );
    let get = exchange(
        &mut module,
        route,
        &label,
        "ask.get",
        json!({"requestID":ASK}),
    )
    .await;
    assert!(get["reply"]["result"].get("kept_for_later").is_none());

    let keep = exchange(
        &mut module,
        route,
        &label,
        KEEP_FOR_LATER,
        json!({"id":ASK}),
    )
    .await;
    assert!(keep["reply"]["result"]["kept_for_later"].is_object());
    let answer = exchange(
        &mut module,
        route,
        &label,
        "ask.persist_answer",
        json!({"requestID":ASK,"answer":"Settings","answeredAt":2_000}),
    )
    .await;
    assert_eq!(answer["reply"]["result"]["ok"], true, "{answer}");
    assert!(answer["reply"]["result"]["request"]
        .get("kept_for_later")
        .is_none());
    let closed = exchange(
        &mut module,
        route,
        &label,
        KEEP_FOR_LATER,
        json!({"id":ASK}),
    )
    .await;
    assert_eq!(closed["reply"]["code"], "ask_not_open", "{closed}");
    files.insert("refused-not-open.json", closed);
    module.shutdown().await;
    record_samples(files, from, now_ms() as i64);
}

fn record_samples(samples: BTreeMap<&str, Value>, from: i64, to: i64) {
    fn normalize(value: &mut Value, from: i64, to: i64) {
        match value {
            Value::Object(fields) => {
                if let Some(Value::Object(mark)) = fields.get_mut("kept_for_later") {
                    let at = mark["at_ms"].as_i64().unwrap();
                    assert!(
                        (from..=to).contains(&at),
                        "out-of-window keep timestamp: {at}"
                    );
                    mark.insert("at_ms".into(), json!("<served-at>"));
                }
                if let Some(Value::Object(as_of)) = fields.get_mut("asOf") {
                    assert!(!as_of["incarnation"].as_str().unwrap().is_empty());
                    assert!(as_of["seq"].as_u64().unwrap() > 0);
                    as_of.insert("incarnation".into(), json!("<watch-incarnation>"));
                    as_of.insert("seq".into(), json!("<watch-seq>"));
                }
                for value in fields.values_mut() {
                    normalize(value, from, to);
                }
            }
            Value::Array(values) => values
                .iter_mut()
                .for_each(|value| normalize(value, from, to)),
            _ => {}
        }
    }
    let mut files: BTreeMap<_, _> = samples
        .into_iter()
        .map(|(name, mut exchange)| {
            normalize(&mut exchange, from, to);
            (
                name,
                format!("{}\n", serde_json::to_string_pretty(&exchange).unwrap()),
            )
        })
        .collect();
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())))
        .collect::<String>();
    files.insert("SHA256SUMS", sums);
    let root = std::env::var_os("ASK_KEEP_FOR_LATER_VECTOR_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/ask-keep-for-later-v1")
        });
    let record = std::env::var_os("UPDATE_ASK_KEEP_FOR_LATER_VECTORS").is_some();
    if record {
        std::fs::create_dir_all(&root).unwrap();
    }
    for (name, bytes) in files {
        let path = root.join(name);
        if record {
            std::fs::write(&path, &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(path).unwrap_or_default(),
            bytes,
            "served sample drifted: {name}"
        );
    }
}

/// The head that asked can be moving, or have left this computer while its
/// question stayed. The reply says so, instead of a failed save to try again.
#[tokio::test]
async fn keeping_a_moving_heads_question_says_that_it_moves() {
    use prefrontal_core_store::agent_move::{released_refusal, FROZEN_REFUSAL};

    let (handler, _root) = crate::bind_identity_tests::initialized_handler_at();
    let store = &handler.state().unwrap().store;
    store
        .record(
            &serde_json::from_value(json!({"requestID": ASK, "recipientKind": "user",
                "askerSessionID": "ses_head", "question": "Which name?", "askedAt": 1000}))
            .unwrap(),
        )
        .unwrap();
    let sql = |sql: &str| {
        store
            .with_board_write_for_test(|conn| conn.execute_batch(sql))
            .unwrap();
    };
    let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
    let route = bind(&mut module, 121, Principal::Direct).await;
    let label = json!({"harness":"ck-desktop", "principal":"direct", "session":"ckdesk-install", "scope":null});

    sql(&format!(
        "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
           VALUES('cut','head','[]','prepared',1);
         INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch)
           VALUES('head','cut',0,1);
         INSERT INTO agent_move_member(cut_id,table_name,row_key,ordinal)
           VALUES('cut','ask_requests',json_array('{ASK}'),0);"
    ));
    let keep = json!({"id": ASK, "note": "later"});
    let moving = exchange(&mut module, route, &label, KEEP_FOR_LATER, keep.clone()).await;
    assert_eq!(moving["reply"]["code"], "agent_move_frozen", "{moving}");
    assert_eq!(moving["reply"]["message"], FROZEN_REFUSAL);
    let reopen = json!({"id": ASK, "revision": 1});
    let moving = exchange(&mut module, route, &label, REOPEN, reopen.clone()).await;
    assert_eq!(moving["reply"]["code"], "agent_move_frozen", "{moving}");

    sql(&format!(
        "DELETE FROM agent_move_freeze;
         INSERT INTO agent_move_tombstone(agent_id,cut_id,destination_machine_id)
           VALUES('head','cut','other-computer');
         INSERT INTO agent_move_kept VALUES('cut','ask_requests',json_array('{ASK}'));"
    ));
    let moved = exchange(&mut module, route, &label, KEEP_FOR_LATER, keep).await;
    assert_eq!(moved["reply"]["code"], "agent_move_released", "{moved}");
    assert_eq!(
        moved["reply"]["message"],
        released_refusal("other-computer")
    );
    let moved = exchange(&mut module, route, &label, REOPEN, reopen).await;
    assert_eq!(moved["reply"]["code"], "agent_move_released", "{moved}");
    module.shutdown().await;
}
