//! Revocation lists and version events answered from the recorded samples.

use super::*;
use crate::basal_core_client::BasalCoreDialer;
use crate::flow_relay::{FlowCallFailure, FlowRoute};
use crate::{route_open::RouteOpenFailure, BoxFuture};
use serde_json::json;
use std::sync::Arc;

macro_rules! vector {
    ($file:literal) => {
        include_str!(concat!(
            "../../../../test-vectors/flow-version-changed-v1/",
            $file
        ))
    };
}
#[cfg(test)]
pub(super) use vector;

pub struct Vector(pub Value);
impl BasalCoreDialer for Vector {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        Box::pin(async { Ok(Arc::new(Self(self.0.clone())) as Arc<dyn FlowRoute>) })
    }
}

impl FlowRoute for Vector {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = if self.0["request"].get("event_name").is_some() {
                "events_get"
            } else {
                "flow.revoked_install_ids"
            };
            assert_eq!(request, json!({"method":method,"params":self.0["request"]}));
            Ok(serde_json::to_vec(&json!({"result": self.0["reply"]})).unwrap())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

pub fn client(vector: &str) -> BasalCoreClient {
    BasalCoreClient::new(Arc::new(Vector(serde_json::from_str(vector).unwrap())))
}

pub fn notice(bytes: &str) -> (Message, Vec<u8>) {
    let raw: Value = serde_json::from_str(bytes).unwrap();
    let mut headers: cortexkit_bus_trait::Headers =
        serde_json::from_value(raw["headers"].clone()).unwrap();
    let message = Message {
        subject: raw["subject"].as_str().unwrap().into(),
        id: headers.remove("Nats-Msg-Id").unwrap(),
        digest: headers["Ck-Content-Digest"].parse().unwrap(),
        headers,
    };
    (
        message,
        raw["payload"].as_str().unwrap().as_bytes().to_vec(),
    )
}

pub fn attach_without_refill(list: &Arc<RevokedInstalls>) -> RevocationDelivery {
    list.state.write().unwrap().deliveries += 1;
    RevocationDelivery(Arc::clone(list))
}

pub async fn ready_cache() -> (Arc<RevokedInstalls>, RevocationDelivery) {
    let list = Arc::new(RevokedInstalls::default());
    let delivery = attach_without_refill(&list);
    list.refill(
        &client(r#"{"request":{},"reply":{"install_ids":[],"next":null}}"#),
        0,
    )
    .await
    .unwrap();
    (list, delivery)
}

pub async fn revoked_event() -> VersionChange {
    let (revoked, payload) = notice(vector!("revoked-event.json"));
    read_version_change(
        &client(vector!("revoked-events-get.json")),
        &revoked,
        Some(&payload),
    )
    .await
    .unwrap()
}

pub fn revoked_notice() -> (Message, Vec<u8>) {
    notice(vector!("revoked-event.json"))
}

pub fn revoked_fetcher() -> BasalCoreClient {
    client(vector!("revoked-events-get.json"))
}
