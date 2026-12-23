use super::{capture_routes, create, error, Capture, DELETE, LIST, SAVE};
use crate::dispatch::persona_authoring::REQUEST_STATUS as STATUS;
use serde_json::{json, Value};

fn status(operation: &str, params: &Value) -> Value {
    json!({"operation":operation, "params":params})
}

pub(super) async fn record_save(capture: &mut Capture, params: &Value, saved: &Value) {
    let done = capture
        .call("request-status-save-done", STATUS, status(SAVE, params))
        .await;
    assert_eq!(done["result"]["state"], "done");
    assert_eq!(done["result"]["reply"].to_string(), saved.to_string());
    let mut different = params.clone();
    different["title"] = json!("A different title");
    let conflict = capture
        .call(
            "request-status-key-conflict",
            STATUS,
            status(SAVE, &different),
        )
        .await;
    error(&conflict, "request_key_conflict");
}

pub(super) async fn record_delete(capture: &mut Capture, params: &Value, deleted: &Value) {
    let done = capture
        .call("request-status-delete-done", STATUS, status(DELETE, params))
        .await;
    assert_eq!(done["result"]["state"], "done");
    assert_eq!(done["result"]["reply"].to_string(), deleted.to_string());
}

pub(super) async fn record_delayed_save(capture: &mut Capture) {
    let params = create("checked-before-save", "checked", "Saved after the check.\n");
    let absent = capture
        .call("request-status-not-recorded", STATUS, status(SAVE, &params))
        .await;
    assert_eq!(absent["result"], json!({"state":"not_recorded"}));
    let saved = capture
        .call("save-after-status", SAVE, params.clone())
        .await;
    assert_eq!(saved["result"]["name"], "local:persona-checked");
    let done = capture
        .call("request-status-after-save", STATUS, status(SAVE, &params))
        .await;
    assert_eq!(
        done["result"],
        json!({"state":"done", "reply":saved["result"]})
    );
}

#[tokio::test]
async fn persona_request_status_does_not_change_personas_or_reserve_keys() {
    let (handler, _root) = crate::bind_identity_tests::initialized_handler_at();
    let advertised: Vec<_> = crate::served_operations()
        .into_iter()
        .filter(|op| op.name == STATUS)
        .map(|op| op.kind)
        .collect();
    assert_eq!(
        advertised,
        [subc_protocol::manifest::ManagementOperationKind::Query]
    );
    let (mut capture, unstamped) = capture_routes(&handler).await;
    let save = create("create", "receipt", "Check this receipt.\n");
    let saved = capture.call("create", SAVE, save.clone()).await;
    let remove = json!({"request_key":"create", "digest":saved["result"]["digest"]});
    let refused_save = create("refused", "receipt", "Already taken.\n");
    error(
        &capture.call("name-taken", SAVE, refused_save.clone()).await,
        "persona_name_taken",
    );
    let before = capture.call("before", LIST, json!({})).await;

    for (case, operation, params) in [
        ("refused-status", SAVE, &refused_save),
        ("delete-status", DELETE, &remove),
        ("delete-status-again", DELETE, &remove),
    ] {
        let reply = capture
            .on(capture.phone, case, STATUS, status(operation, params))
            .await;
        assert_eq!(reply["result"], json!({"state":"not_recorded"}), "{reply}");
    }

    for (case, params, field) in [
        ("bad-operation", status(LIST, &save), "operation"),
        ("bad-params", status(SAVE, &json!([])), "params"),
        ("missing-key", status(DELETE, &json!({})), "request_key"),
    ] {
        let reply = capture.call(case, STATUS, params).await;
        error(&reply, "invalid_params");
        assert_eq!(reply["detail"]["field"], field);
    }
    error(
        &capture
            .on(unstamped, "unstamped-status", STATUS, status(SAVE, &save))
            .await,
        "caller_not_admitted",
    );
    assert_eq!(capture.call("after", LIST, json!({})).await, before);
    assert_eq!(
        capture
            .call("delete-after-status", DELETE, remove.clone())
            .await["result"],
        json!({"digest":remove["digest"]})
    );

    handler
        .state()
        .unwrap()
        .store
        .with_board_write_for_test(|conn| {
            conn.execute_batch("ALTER TABLE private_persona_request RENAME TO unavailable_receipt")
        })
        .unwrap();
    error(
        &capture
            .call("read-error", STATUS, status(SAVE, &save))
            .await,
        "store_error",
    );
}
