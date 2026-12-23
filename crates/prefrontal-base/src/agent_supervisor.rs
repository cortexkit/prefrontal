//! Entorhinal owns supervisor validation and persistence. The `agent.changes`
//! consumer updates the local reporting tree from Entorhinal's change feed,
//! not from the mutation reply.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::agent_identity_relay::{IdentityRelay, RelayFailure};

pub const OP: &str = "agent.set_supervisor";

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisorChange<'a> {
    pub agent_id: &'a str,
    #[serde(borrow, deserialize_with = "required_nullable")]
    pub supervisor_agent_id: Option<&'a str>,
    pub request_key: &'a str,
}

fn required_nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer)
}

impl SupervisorChange<'_> {
    pub fn from_params(params: &Value) -> Option<SupervisorChange<'_>> {
        let change = SupervisorChange::deserialize(params).ok()?;
        (!change.agent_id.is_empty()
            && !change.request_key.is_empty()
            && change.supervisor_agent_id.is_none_or(|id| !id.is_empty()))
        .then_some(change)
    }

    pub async fn relay(&self, relay: &dyn IdentityRelay) -> Result<Value, RelayFailure> {
        let payload = serde_json::to_value(self).expect("supervisor request serializes");
        let result = relay.call(OP, payload).await?;
        if result.get("supervisor_agent_id") == Some(&serde_json::json!(self.supervisor_agent_id))
            && result["incarnation"].is_string()
            && result["generation"].as_u64().is_some()
        {
            Ok(result)
        } else {
            Err(RelayFailure::OutcomeUnknown(
                "unreadable supervisor acknowledgement".into(),
            ))
        }
    }
}
