use std::path::Path;

use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest, Sha256};
use subc_client_rs::config::{
    ConfigAppliedRequest, ConfigChanged, ConfigGetReply, ConfigGetRequest, Schema,
};
use subc_control::config::{ConfigControlRequest, ConfigControlResponse, ConfigWatchResponse};
use subc_protocol::ErrorBody;

fn decode<T: DeserializeOwned>(sample: &str, body: &Value) -> T {
    serde_json::from_value(body.clone()).unwrap_or_else(|error| panic!("{sample}: {error}"))
}

#[test]
fn managed_config_all_tagged_settings_vectors_use_typed_sdk_wire() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/config-settings-v1");
    let manifest = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let mut count = 0;
    for row in manifest.lines() {
        let (sum, name) = row.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), sum, "{name}");
        let sample: Value = serde_json::from_slice(&bytes).unwrap();
        match name {
            "project-changed.json" => {
                let changed: ConfigChanged = decode(name, &sample);
                assert!(changed.project_id.is_some());
            }
            "project-applied.json" => {
                let applied: ConfigAppliedRequest = decode(name, &sample["request"]);
                assert!(applied.project_id.is_some() && applied.result.is_ack());
                assert_eq!(sample["reply"]["op"], "config.applied");
            }
            name if name.starts_with("project-get-") => {
                let request: ConfigGetRequest = decode(name, &sample["request"]);
                let reply: ConfigGetReply = decode(name, &sample["reply"]);
                let view = reply.pending.or(reply.active).unwrap();
                assert_eq!(view.project_id, request.project_id);
                assert!(view.project_id.is_some());
            }
            name if sample.get("event").is_some() => {
                let _: ConfigWatchResponse = decode(name, &sample);
            }
            name if sample.get("request").is_some() => {
                let _: ConfigControlRequest = decode(name, &sample["request"]);
                if sample["reply"].get("code").is_some() {
                    let error: ErrorBody = decode(name, &sample["reply"]);
                    assert!(!error.code.is_empty());
                } else {
                    let _: ConfigControlResponse = decode(name, &sample["reply"]);
                }
            }
            name if name.ends_with(".request.json") => {
                let _: ConfigControlRequest = decode(name, &sample);
            }
            name if name.ends_with(".reply.json") => {
                let reply: ConfigControlResponse = decode(name, &sample);
                if let ConfigControlResponse::Schema { schema, .. } = reply {
                    Schema::new(schema).unwrap_or_else(|error| panic!("{name}: {error:?}"));
                }
            }
            _ => panic!("untested settings body: {name}"),
        }
        count += 1;
    }
    assert_eq!(count, 52, "config-settings-v1-v1.3 sample count");
}
