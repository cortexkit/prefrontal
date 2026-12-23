use std::sync::Arc;

use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsConnection;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;

use super::access_hints::{self, single_header};
use crate::plan_refresh_requests::{Requests, REQUESTS};

const MODULE: &str = "cerebellum";
const EVENT: &str = "ability_access_changed";

pub async fn watch(
    connection: NatsConnection,
    account: AccountNames,
    store: Arc<AlfonsoCoreStore>,
) {
    let Some(subject) = access_hints::subject(&account, MODULE, EVENT) else {
        return;
    };
    let mut reader = HintReader::default();
    access_hints::watch(
        connection,
        subject,
        "the bus refused the Cerebellum ability-access hint subscription; the subscription is retried",
        |message| reader.handle(&store, &REQUESTS, message.headers.as_ref(), &message.payload),
    )
    .await;
}

#[derive(Default)]
pub(crate) struct HintReader {
    malformed_reported: bool,
    unknown_reported: bool,
    lookup_reported: bool,
}

impl HintReader {
    pub(crate) fn handle(
        &mut self,
        store: &AlfonsoCoreStore,
        requests: &Requests,
        headers: Option<&async_nats::HeaderMap>,
        body: &[u8],
    ) {
        let Some(agent) = headers.and_then(|headers| changed_agent(headers, body)) else {
            if !self.malformed_reported {
                tracing::info!("ignoring a malformed hint from Cerebellum ability access");
                self.malformed_reported = true;
            }
            return;
        };
        requests.ability_access.notify_one();
        match store.get_agent_row(agent) {
            Ok(Some(_)) => {
                crate::ability_guides::invalidate(agent);
                requests.enqueue(agent);
            }
            Ok(None) if !self.unknown_reported => {
                tracing::info!("ignoring a Cerebellum ability-access hint for an unknown agent");
                self.unknown_reported = true;
            }
            Err(error) if !self.lookup_reported => {
                tracing::warn!(%error, "could not look up the agent for a Cerebellum ability-access hint");
                self.lookup_reported = true;
            }
            _ => {}
        }
    }
}

fn changed_agent<'a>(headers: &'a async_nats::HeaderMap, body: &[u8]) -> Option<&'a str> {
    #[derive(Deserialize)]
    struct Body {
        agent_id: String,
        ability: String,
        state: String,
    }

    let agent = single_header(headers, "agent")?;
    let ability = single_header(headers, "ability")?;
    let body: Body = serde_json::from_slice(body).ok()?;
    // The state is only part of the wire shape. Authorization is checked when the plan composes.
    (body.agent_id == agent && body.ability == ability && !body.state.trim().is_empty())
        .then_some(agent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ability_access_reader_is_live_only() {
        let account = AccountNames::derive("box_test").unwrap();
        assert_eq!(
            access_hints::subject(&account, MODULE, EVENT).as_deref(),
            Some("ck.box_test.live.cerebellum.ability_access_changed.v1")
        );
        assert!(!super::super::event_cursor::core_event_filter(&account)
            .unwrap()
            .accepts("ck.box_test.event.cerebellum.ability_access_changed.v1"));
    }
}
