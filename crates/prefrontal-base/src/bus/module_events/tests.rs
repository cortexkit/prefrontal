use super::*;
use serde_json::Value;
use std::sync::Mutex;

fn account() -> AccountNames {
    AccountNames::derive("account").unwrap()
}

fn vectors() -> Value {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/templates/lifecycle.json"
    )))
    .unwrap()
}
fn message(v: &Value) -> async_nats::Message {
    let mut headers = async_nats::HeaderMap::new();
    for (name, value) in v["headers"].as_object().unwrap() {
        headers.insert(name.as_str(), value.as_str().unwrap());
    }
    async_nats::Message {
        subject: v["subject"].as_str().unwrap().into(),
        reply: None,
        payload: v["payload"].as_str().unwrap().as_bytes().to_vec().into(),
        headers: Some(headers),
        status: None,
        description: None,
        length: 0,
    }
}
struct Fetcher {
    calls: Mutex<Vec<(String, EventsGetRequest)>>,
    reply: Value,
}
#[async_trait]
impl BodyFetcher for Fetcher {
    async fn events_get(
        &self,
        module: &str,
        request: &EventsGetRequest,
    ) -> Result<EventBody, FetchError> {
        self.calls
            .lock()
            .unwrap()
            .push((module.into(), request.clone()));
        serde_json::from_value(self.reply.clone())
            .map_err(|e| FetchError::Unavailable(e.to_string()))
    }
}

#[tokio::test]
async fn not_delivered_step2_turn_ended_decodes_but_generic_fetch_rejects_non_jcs_body() {
    use crate::not_delivered_step2_samples::{Sample, SAMPLES};
    use sha2::{Digest, Sha256};
    for sample in SAMPLES {
        let wire = Sample::value(sample.turn_notice);
        let mut headers = async_nats::HeaderMap::new();
        for (name, values) in wire["headers"].as_object().unwrap() {
            for value in values.as_array().unwrap() {
                headers.append(name.as_str(), value.as_str().unwrap());
            }
        }
        let message = async_nats::Message {
            subject: wire["subject"].as_str().unwrap().into(),
            reply: None,
            payload: wire["payload"].as_str().unwrap().as_bytes().to_vec().into(),
            headers: Some(headers),
            status: None,
            description: None,
            length: 0,
        };
        let notice = decode_notice(
            &message,
            "thalamus-harness",
            &AccountNames::derive("synthetic_account").unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(notice.event_name, "turn_ended");
        assert_eq!(notice.version, 1);
        let fetcher = Fetcher {
            calls: Mutex::new(Vec::new()),
            reply: Sample::value(sample.events_get),
        };
        let reply: EventBody = serde_json::from_value(fetcher.reply.clone()).unwrap();
        assert_eq!(reply.body.as_bytes(), sample.turn_body, "{}", sample.name);
        assert_eq!(reply.event_key, notice.event_key);
        assert_eq!(reply.digest, notice.digest);
        assert_eq!(
            format!("{:x}", Sha256::digest(reply.body.as_bytes())),
            notice.digest
        );
        let body = Sample::value(reply.body.as_bytes());
        assert_eq!(body["outcome"], "failed", "{}", sample.name);
        assert_eq!(body["error_class"], "unknown", "{}", sample.name);
        assert!(body.get("detail").is_none());
        assert_eq!(
            notice.header("session_ref").unwrap(),
            body["session_ref"].as_str().unwrap()
        );
        // There is no Agent Runner turn_ended domain consumer in prefrontal.
        // The shared Basal verifier sorts object keys, whereas Agent Runner
        // hashes struct-serialized bytes (session_ref first, not at_ms first).
        let jcs = prefrontal_core_store::bus_outbox::canonical_body_bytes(&body).unwrap();
        assert!(jcs.starts_with(b"{\"at_ms\":"));
        assert!(reply.body.starts_with("{\"session_ref\":"));
        assert_ne!(jcs, reply.body.as_bytes());
        assert_eq!(
            fetch_verified(&fetcher, &notice).await,
            Err(ReadError::Content(
                "event body is not exact canonical JSON".into()
            )),
            "{}",
            sample.name
        );
        let calls = fetcher.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "thalamus-harness");
        assert_eq!(calls[0].1.event_key, reply.event_key);
        assert_eq!(calls[0].1.event_name, "turn_ended");
    }
}

#[test]
fn captured_module_event_body_digests_match_exact_canonical_strings() {
    let v = vectors();
    for event in v["events"].as_array().unwrap() {
        let reply: EventBody =
            serde_json::from_str(event["events_get_reply"].as_str().unwrap()).unwrap();
        let body: Value = serde_json::from_str(&reply.body).unwrap();
        assert_eq!(
            prefrontal_core_store::bus_outbox::canonical_body_bytes(&body).unwrap(),
            reply.body.as_bytes()
        );
        assert_eq!(
            prefrontal_core_store::bus_outbox::canonical_body_digest(&body).unwrap(),
            event["headers"]["Ck-Content-Digest"].as_str().unwrap()
        );
    }
}

#[tokio::test]
async fn module_event_reader_fetches_captured_notices_and_preserves_reply_bytes() {
    let v = vectors();
    for event in v["events"].as_array().unwrap() {
        let notice = decode_notice(&message(event), "basal", &account())
            .unwrap()
            .unwrap();
        let fetcher = Fetcher {
            calls: Mutex::new(Vec::new()),
            reply: serde_json::from_str(event["events_get_reply"].as_str().unwrap()).unwrap(),
        };
        let reply = fetch_verified(&fetcher, &notice).await.unwrap();
        let expected: EventBody =
            serde_json::from_str(event["events_get_reply"].as_str().unwrap()).unwrap();
        assert_eq!(reply, expected);
        let calls = fetcher.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "basal");
        assert_eq!(
            serde_json::to_string(&calls[0].1).unwrap(),
            event["events_get_request"].as_str().unwrap()
        );
    }
}

#[tokio::test]
async fn module_event_reader_accepts_a_pending_publish_acknowledgement() {
    let event = vectors()["events"][0].clone();
    let notice = decode_notice(&message(&event), "basal", &account())
        .unwrap()
        .unwrap();
    let mut reply: Value =
        serde_json::from_str(event["events_get_reply"].as_str().unwrap()).unwrap();
    reply["published_at"] = Value::Null;
    let fetcher = Fetcher {
        calls: Mutex::new(Vec::new()),
        reply,
    };
    assert_eq!(
        fetch_verified(&fetcher, &notice)
            .await
            .unwrap()
            .published_at,
        None
    );
}

#[tokio::test]
async fn module_event_reader_rejects_wrong_echoed_event_identity() {
    let event = vectors()["events"][0].clone();
    let notice = decode_notice(&message(&event), "basal", &account())
        .unwrap()
        .unwrap();
    let mut reply: Value =
        serde_json::from_str(event["events_get_reply"].as_str().unwrap()).unwrap();
    reply["event_key"] = serde_json::json!("another-event");
    let fetcher = Fetcher {
        calls: Mutex::new(Vec::new()),
        reply,
    };
    assert!(matches!(
        fetch_verified(&fetcher, &notice).await,
        Err(ReadError::IdentityMismatch)
    ));
}

#[tokio::test]
async fn module_event_reader_rejects_noncanonical_body_spelling() {
    let event = vectors()["events"][0].clone();
    let notice = decode_notice(&message(&event), "basal", &account())
        .unwrap()
        .unwrap();
    let mut reply: Value =
        serde_json::from_str(event["events_get_reply"].as_str().unwrap()).unwrap();
    reply["body"] = serde_json::json!(format!(" {}", reply["body"].as_str().unwrap()));
    let fetcher = Fetcher {
        calls: Mutex::new(Vec::new()),
        reply,
    };
    assert!(matches!(
        fetch_verified(&fetcher, &notice).await,
        Err(ReadError::Content(_))
    ));
}

#[test]
fn module_event_notice_rejects_foreign_module_and_prefixed_digest() {
    let mut event = vectors()["events"][0].clone();
    assert!(decode_notice(&message(&event), "plexus", &account()).is_err());
    event["headers"]["Ck-Content-Digest"] = serde_json::json!(format!(
        "sha256:{}",
        event["headers"]["Ck-Content-Digest"].as_str().unwrap()
    ));
    assert!(decode_notice(&message(&event), "basal", &account()).is_err());
}

#[test]
fn module_event_notice_rejects_an_inline_body_payload() {
    let event = vectors()["events"][0].clone();
    let mut message = message(&event);
    message.payload = event["events_get_reply"]
        .as_str()
        .unwrap()
        .as_bytes()
        .to_vec()
        .into();
    assert!(decode_notice(&message, "basal", &account()).is_err());
}

#[test]
fn module_event_reader_parses_hierarchical_names_and_optional_readers() {
    let mut message = message(&vectors()["events"][0]);
    for reader in [None, Some(prefrontal_core::MODULE_ID), Some("broca")] {
        message.subject = match reader {
            None => account()
                .event_subject("basal", "flow.instance.created", 2)
                .unwrap(),
            Some(reader) => account()
                .event_subject_with_reader("basal", "flow.instance.created", 2, reader)
                .unwrap(),
        }
        .into();
        let notice = decode_notice(&message, "basal", &account()).unwrap();
        if reader == Some("broca") {
            assert!(notice.is_none());
        } else {
            let notice = notice.unwrap();
            assert_eq!(notice.module_id, "basal");
            assert_eq!(notice.event_name, "flow.instance.created");
            assert_eq!(notice.version, 2);
        }
    }
}

#[test]
fn module_event_reader_refuses_wrong_accounts_and_malformed_subjects() {
    let mut message = message(&vectors()["events"][0]);
    for (subject, refusal) in [
        (
            "ck.other.event.basal.flow_instance_created.v1",
            "module event notice has the wrong subject",
        ),
        (
            "ck.account.event.basal.flow_instance_created.v1.prefrontal.extra",
            "module event notice has the wrong subject",
        ),
        (
            "ck.account.event.basal.flow_instance_created.v0",
            "module event notice has invalid version",
        ),
        (
            "ck.account.event.basal.flow_instance_created.v01",
            "module event notice has invalid version",
        ),
    ] {
        message.subject = subject.into();
        assert_eq!(
            decode_notice(&message, "basal", &account()).unwrap_err(),
            refusal
        );
    }
}
