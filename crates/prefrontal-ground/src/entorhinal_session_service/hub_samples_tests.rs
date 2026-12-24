#[cfg(test)]
use super::check_claim;
use super::{AgentWhereParams, SessionService};
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
#[cfg(test)]
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;

const BYTES: &[u8] = include_bytes!("../../../../test-vectors/hub-samples-v1/where-hub.json");
pub const BOX_HOLDER: &str = "0123456789abcdef0123456789abcdef";
pub const LEGACY_HOLDER: &str = "engram:11111111111111111111111111111111";

#[derive(Deserialize)]
pub struct WhereCase<'a> {
    op: &'a str,
    request: AgentWhereParams,
    #[serde(borrow)]
    reply: &'a RawValue,
}

pub fn cases() -> [WhereCase<'static>; 2] {
    serde_json::from_slice(BYTES).unwrap()
}

impl WhereCase<'_> {
    pub fn agent_id(&self) -> &str {
        &self.request.agent_id
    }

    pub fn entry(&self) -> String {
        #[derive(Deserialize)]
        struct Reply<'a> {
            #[serde(borrow)]
            result: &'a RawValue,
        }

        let reply: Reply<'_> = serde_json::from_str(self.reply.get()).unwrap();
        // Batch and watch entries add an agent ID to the single-reply result.
        format!(
            "{{\"agent_id\":{},{}",
            serde_json::to_string(self.agent_id()).unwrap(),
            reply.result.get().strip_prefix('{').unwrap()
        )
    }
}

pub fn local_variant(box_claim: &str) -> String {
    // The recording has no local box claim. Keep the holder bytes and change
    // only the server's verdict to exercise local admission.
    let remote = "\"status\":\"held_elsewhere\"";
    assert!(box_claim.contains(remote));
    box_claim.replacen(remote, "\"status\":\"held_here\"", 1)
}

#[async_trait::async_trait]
impl SessionService for WhereCase<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        assert_eq!(method, self.op);
        assert_eq!(params, json!({"agent_id":self.agent_id()}));
        Ok(self.reply.get().as_bytes().to_vec())
    }
}

#[tokio::test]
async fn where_accepts_hub_and_pre_switch_holders_and_follows_status() {
    assert_eq!(
        format!("{:x}", Sha256::digest(BYTES)),
        "4d8a78ea396f5cd2958b03cc6f93d92d3a1d5e6b1768b195e65fb95fb6cbcacc"
    );
    let [hub, legacy] = cases();
    for (case, holder, epoch) in [(&hub, BOX_HOLDER, 1), (&legacy, LEGACY_HOLDER, 5)] {
        let error = check_claim(case, case.agent_id()).await.unwrap_err();
        assert_eq!(error.code, "agent_held_elsewhere");
        assert_eq!(
            error.detail.unwrap(),
            json!({"holder":holder,"epoch":epoch})
        );
    }

    let local_reply = local_variant(hub.reply.get());
    let local = WhereCase {
        reply: serde_json::from_str(&local_reply).unwrap(),
        ..hub
    };
    check_claim(&local, local.agent_id()).await.unwrap();
}
