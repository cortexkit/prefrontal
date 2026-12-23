use super::*;

const SESSION: &str = "ses_00000000000000000000000000000001";

fn assert_request(bytes: &[u8], method: &str, params: Value) {
    let captured: Value = serde_json::from_slice(bytes).unwrap();
    let emitted: Value = serde_json::from_slice(&body("method", method, params)).unwrap();
    assert_eq!(emitted, captured);
}

#[test]
fn captured_media_listing_preserves_unsupported_flag() {
    assert_request(
        include_bytes!("../../../../../../test-vectors/thalamus-reader-checks/import-media-v1/media-list.request.json"),
        "import.list_sources",
        json!({"harness": "opencode2"}),
    );
    let result = decode_call(Ok(include_bytes!("../../../../../../test-vectors/thalamus-reader-checks/import-media-v1/media-list.reply.json").to_vec())).unwrap();
    let rows = result["sessions"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["session"], SESSION);
    assert_eq!(rows[0]["supported"], false);
    assert_eq!(
        rows[0]["unsupported"],
        json!({"code": "opencode_media_blob", "entry": "msg_media"})
    );
}

#[test]
fn captured_media_prepare_refusal_preserves_reason() {
    assert_request(
        include_bytes!("../../../../../../test-vectors/thalamus-reader-checks/import-media-v1/media-prepare.request.json"),
        "import.prepare",
        import_params("media-prepare"),
    );
    assert_refusal(include_bytes!("../../../../../../test-vectors/thalamus-reader-checks/import-media-v1/media-prepare.reply.json"));
}

fn import_params(id: &str) -> Value {
    json!({"import_id": id, "request_key": id,
        "source": {"harness": "opencode2", "session": SESSION}, "tag_floor": 100})
}

fn assert_refusal(bytes: &[u8]) {
    let capture: Value = serde_json::from_slice(bytes).unwrap();
    let error = serde_json::from_value::<ErrorBody>(capture["error"].clone()).unwrap();
    for reply in [Ok(bytes.to_vec()), Err(CallError::Module(error))] {
        let OwnerOutcome::Stop { code, detail } = decode_call(reply).unwrap_err().outcome() else {
            panic!("expected a terminal owner refusal");
        };
        assert_eq!(code, "unsupported");
        assert_eq!(
            detail,
            json!({"code": "opencode_media_blob", "entry": "msg_media",
                "owner_message": "the source chat cannot be imported"})
        );
    }
}
