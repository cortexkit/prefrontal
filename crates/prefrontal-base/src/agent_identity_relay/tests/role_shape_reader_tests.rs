use super::*;
use subc_client_rs::CallError;

const PLAIN: &[u8] = include_bytes!(
    "../../../../../test-vectors/entorhinal-reader-checks/catalog-hire-v1-role-shape-pretag/create-role-shape-refusals.json"
);
const CATALOG: &[u8] = include_bytes!(
    "../../../../../test-vectors/entorhinal-reader-checks/catalog-hire-v1-role-shape-pretag/refusals.json"
);
const PRIOR_CATALOG: &[u8] =
    include_bytes!("../../../../../test-vectors/catalog-hire-v1/refusals.json");

#[test]
fn role_shape_reader_vectors_match_the_delivered_bytes() {
    assert_eq!(
        format!("{:x}", Sha256::digest(PLAIN)),
        "bd31e3a2da6248440a340cb513b630dc81ef7c5f8deec233ff90833f0de55d03"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(CATALOG)),
        "7729136bcfd425b4b01c47b27d0b082b7756556d1859a8305f33fc2ad7a41cd7"
    );

    let role_shape = |bytes| {
        let rows: Vec<Value> = serde_json::from_slice(bytes).unwrap();
        let row = rows
            .iter()
            .find(|row| row["case"] == "invalid_role_shape")
            .unwrap();
        serde_json::from_str::<Value>(row["reply_bytes"].as_str().unwrap()).unwrap()
    };
    let before = role_shape(PRIOR_CATALOG);
    let after = role_shape(CATALOG);
    assert_eq!(after["code"], before["code"]);
    assert_eq!(after["message"], before["message"]);
    assert!(before["detail"].is_null());
    assert_eq!(
        after["detail"],
        json!({
            "role": "assistant", "project_id": true, "workspace_id": false, "reason": "shape"
        })
    );
}

#[tokio::test]
async fn role_shape_reader_replays_refusals_of_frozen_create_intents() {
    let (_dir, store) = store(true);
    for (bytes, install) in [(PLAIN, false), (CATALOG, true)] {
        let rows: Vec<Value> = serde_json::from_slice(bytes).unwrap();
        for row in rows
            .iter()
            .filter(|row| !install || row["case"] == "invalid_role_shape")
        {
            let request: Value =
                serde_json::from_str(row["request_bytes"].as_str().unwrap()).unwrap();
            assert_eq!(request["method"], ops::OP_CREATE);
            assert_eq!(request["params"].get("install").is_some(), install);
            let raw = row["reply_bytes"].as_str().unwrap();
            let expected: Value = serde_json::from_str(raw).unwrap();
            let error: ErrorBody = serde_json::from_str(raw).unwrap();
            let link = Script::new(vec![Err(classify_call_error(CallError::Module(error)))]);
            // Resume the old approval shape as persisted, without re-admitting it
            // as a new hire request under current install syntax.
            let intent = store
                .freeze_agent_identity_relay(
                    &new_intent(
                        ops::OP_CREATE,
                        request["params"].clone(),
                        super::key(&request["params"]).unwrap(),
                    ),
                    None,
                    None,
                    None,
                    1,
                )
                .unwrap();
            let key = intent.request_key.clone();
            let error = resume_hire_create(&store, &link, intent).await.unwrap_err();
            assert_eq!(error.upstream_code.as_deref(), Some("invalid_role_shape"));
            assert_eq!(error.message, expected["message"]);
            assert_eq!(error.detail.as_ref(), Some(&expected["detail"]));
            assert_eq!(
                link.calls.lock().unwrap().as_slice(),
                &[(ops::OP_CREATE.into(), request["params"].clone())]
            );
            let saved = store.agent_identity_relay_intent(&key).unwrap().unwrap();
            assert_eq!(saved.outcome_kind.as_deref(), Some("refusal"));
            assert_eq!(saved.outcome, Some(expected));
        }
    }
}
