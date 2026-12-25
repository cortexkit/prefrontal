//! The samples of both sender key operations once the vault holds a secret for
//! each phone.

use super::*;

const PHONE: &str = "425ed4e4a36b30ea21b90e21c712c649";
const SAMPLE_DIR: &str = "../../test-vectors/push-sender-keys-v3";

/// Both operations with the ids of secrets, recorded from the real handler. Set
/// `UPDATE_PUSH_SENDER_KEYS_VECTORS=1` to write the files anew.
#[tokio::test]
async fn secret_id_op_samples_are_the_ops_output() {
    use sha2::{Digest, Sha256};

    let (_dir, store, vault, auth) = auth("push-sender-keys-v3");
    vault.newest_has_secret.store(true, Ordering::SeqCst);
    auth.replace_announcements_for_test(Announced {
        vault_secrets: Some(true),
        submit_v3: Some(true),
    });
    let seal_key = "a1".repeat(32);
    let secret = "c3".repeat(8);
    let ack = |secret_ids: Value| {
        json!({
            "keyIds": [SECOND_SENDER_KEY_ID, MAC_SENDER_KEY_ID],
            "sealKey": seal_key,
            "secretIds": secret_ids,
        })
    };
    let mut without_older = ack(json!({MAC_SENDER_KEY_ID: secret}));
    without_older["keyIds"] = json!([SECOND_SENDER_KEY_ID]);
    let mut without_member = ack(json!({}));
    without_member.as_object_mut().unwrap().remove("secretIds");

    let mut files = std::collections::BTreeMap::new();
    for (name, method, params, noted) in [
        ("sender-keys", OP_SENDER_KEYS, json!({}), false),
        (
            "ack-with-secret-id",
            OP_SENDER_KEY_ACK,
            ack(json!({SECOND_SENDER_KEY_ID: secret})),
            true,
        ),
        (
            "ack-secret-of-a-key-not-held",
            OP_SENDER_KEY_ACK,
            without_older,
            true,
        ),
        (
            "ack-secret-id-wrong-length",
            OP_SENDER_KEY_ACK,
            ack(json!({SECOND_SENDER_KEY_ID: "c3".repeat(7)})),
            true,
        ),
        (
            "ack-secret-id-uppercase",
            OP_SENDER_KEY_ACK,
            ack(json!({SECOND_SENDER_KEY_ID: "C3".repeat(8)})),
            true,
        ),
        (
            "ack-secret-ids-not-an-object",
            OP_SENDER_KEY_ACK,
            ack(json!([secret])),
            true,
        ),
        (
            "ack-without-secret-ids",
            OP_SENDER_KEY_ACK,
            without_member,
            false,
        ),
    ] {
        let mut sample = json!({"method": method, "params": params});
        match auth.serve_phone_op(method, &params, Some(PHONE), 10).await {
            Ok(result) => sample["result"] = result,
            Err(error) => sample["error"] = error_wire(error),
        }
        assert_eq!(
            store
                .push_phone_ack(PHONE)
                .unwrap()
                .secret_ids
                .get(SECOND_SENDER_KEY_ID),
            noted.then_some(&secret),
            "{name}"
        );
        files.insert(
            format!("{name}.json"),
            serde_json::to_string_pretty(&sample).unwrap() + "\n",
        );
    }
    let sums: String = files
        .iter()
        .map(|(name, text)| format!("{:x}  {name}\n", Sha256::digest(text)))
        .collect();
    files.insert("SHA256SUMS".into(), sums);

    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(SAMPLE_DIR);
    if std::env::var_os("UPDATE_PUSH_SENDER_KEYS_VECTORS").is_some() {
        for (name, text) in &files {
            std::fs::write(dir.join(name), text).unwrap();
        }
    }
    for (name, text) in &files {
        assert_eq!(
            &std::fs::read_to_string(dir.join(name)).unwrap(),
            text,
            "push-sender-keys-v3/{name} changed"
        );
    }
}
