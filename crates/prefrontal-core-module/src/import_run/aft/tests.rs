use prefrontal_base::import_run::OwnerOutcome;
use sha2::{Digest, Sha256};

use super::*;
use crate::runner_head_runtime::import_run::wire;

#[test]
fn aft_copy_session_v1_decodes_frozen_handler_samples() {
    // Hashes of the request/reply pairs recorded from agent_data.copy_session.
    let samples: &[(&[u8], &str, Option<&str>)] = &[
        (
            include_bytes!("samples/done.json"),
            "b55f20e775bb0653f554e39c1fc37d9b099d65cba1e0116ec790e24e8648b20a",
            None,
        ),
        (
            include_bytes!("samples/already-done.json"),
            "cefa2070eb829fb1f735f977633fa42ca30f340fd86e0b089bb66868bddf6977",
            None,
        ),
        (
            include_bytes!("samples/done-with-drops.json"),
            "843dba7cfe4a1e429ada340d269d7930a19fd36581091c4644ec6f74f2c91693",
            None,
        ),
        (
            include_bytes!("samples/nothing-to-copy.json"),
            "e95715dac9f7e2137ea2cff6ca45a77f3b72f8578eedbdec43e23cbcdd72bcf4",
            None,
        ),
        (
            include_bytes!("samples/invalid-params.json"),
            "e92729d3a2690a557d8844c7699951d6ba1d23dbd6d9c3b6db4775e7a684831b",
            Some("invalid_params"),
        ),
        (
            include_bytes!("samples/not-allowed.json"),
            "eca6e9deada9bb93fbcf29ca5253b9b029289b1e4797f0f30391cfe127e85b71",
            Some("not_allowed"),
        ),
        (
            include_bytes!("samples/request-key-conflict.json"),
            "0ff9f313fce57ac50ee46b2a4e75836c3976e62b9390e7f02333bbea9e5ad1ed",
            Some("request_key_conflict"),
        ),
        (
            include_bytes!("samples/target-not-empty.json"),
            "af6acbb4e36c4a903d41e676a5f881333d434b6666c4b73e6a1fd77c4f6279fc",
            Some("target_not_empty"),
        ),
    ];
    for (bytes, hash, refusal) in samples {
        assert_eq!(&format!("{:x}", Sha256::digest(bytes)), hash);
        let pair: Value = serde_json::from_slice(bytes).unwrap();
        let params = &pair["request"]["params"];
        let source = if params["to"]["harness"] == "broca" {
            "oh-my-pi"
        } else {
            "pi"
        };
        let body = wire::body(
            "op",
            COPY_SESSION,
            copy_params(
                params["request_key"].as_str().unwrap(),
                source,
                "old-chat",
                params["to"]["harness"].as_str().unwrap(),
                "new-chat",
                params["folder"].as_str().unwrap(),
            ),
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            pair["request"]
        );
        match (
            wire::decode(pair["reply"].clone()).and_then(decode_done),
            refusal,
        ) {
            (Ok(decoded), None) => assert_eq!(decoded, pair["reply"]),
            (Err(error), Some(expected)) => {
                let module_error =
                    subc_client_rs::CallError::Module(subc_protocol::ErrorBody::new(
                        *expected,
                        pair["reply"]["message"].as_str().unwrap(),
                    ));
                for error in [error, wire::decode_call(Err(module_error)).unwrap_err()] {
                    assert!(
                        matches!(error.outcome(), OwnerOutcome::Stop { code, detail }
                        if code == *expected && detail == json!({"owner_message": pair["reply"]["message"]}))
                    );
                }
            }
            _ => panic!("unexpected outcome for AFT sample {hash}"),
        }
    }
}

#[test]
fn aft_uses_legacy_opencode_and_retries_busy() {
    assert_eq!(
        copy_params(
            "copy",
            "opencode2",
            "old",
            "opencode2",
            "new",
            "/project/app"
        ),
        json!({
            "request_key": "copy",
            "from": {"harness": "opencode", "session": "old"},
            "to": {"harness": "opencode2", "session": "new"},
            "folder": "/project/app",
        })
    );
    assert!(
        matches!(WireError::refusal("busy").outcome(), OwnerOutcome::Retry { code, .. } if code == "busy")
    );
}
