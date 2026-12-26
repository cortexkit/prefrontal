use prefrontal_core_store::hire_request::{HirePlacement, HireRequest};
use serde_json::json;

use crate::agent_identity_relay::RelayFailure;
use crate::manager_runtime::ManagerRuntime;

/// How far back a start looks for hires whose pick a stop may have cut off.
const RECENT_HIRE_MS: i64 = 60 * 60_000;

impl ManagerRuntime {
    /// Pick again for the hires of the last hour: core may have stopped right after one was
    /// done. Entorhinal answers a repeated request from its cache, so nothing is picked twice.
    pub fn seed_packs_of_recent_hires(&self, now: i64) {
        match self
            .store
            .head_hires_started_since(now.saturating_sub(RECENT_HIRE_MS))
        {
            Ok(hires) => hires
                .iter()
                .for_each(|request| self.seed_hire_default_pack(request)),
            Err(error) => tracing::warn!(%error, "could not read the hires before this start"),
        }
    }

    /// Pick the default pack of a hired head's project, without letting anyone
    /// wait for it: the hire is done, and its answer doesn't depend on the pack.
    /// Call it once the answer is saved.
    pub(super) fn seed_hire_default_pack(&self, request: &HireRequest) {
        let HirePlacement::Head(project_id) = &request.placement else {
            return;
        };
        let relay = self.assertion_identity_relay();
        let project_id = project_id.clone();
        // Entorhinal caches the reply under this key and never replaces an
        // existing pack.
        let params = json!({
            "request_key": format!("hire-default-pack:{}", request.request_key),
            "project_id": project_id,
        });
        tokio::spawn(async move {
            match relay.call("project.set_default_pack", params).await {
                Ok(reply) => {
                    if let Some(reason) = reply["reason"].as_str().filter(|reason| is_skip(reason))
                    {
                        log_skip(&project_id, reason);
                    }
                }
                Err(
                    RelayFailure::Refused(error) | RelayFailure::VerifiedEntorhinalRefusal(error),
                ) if is_skip(&error.code) => {
                    log_skip(&project_id, &error.code);
                }
                Err(error) => {
                    tracing::warn!(%project_id, ?error, "could not seed hired head's project pack")
                }
            }
        });
    }
}

fn is_skip(code: &str) -> bool {
    matches!(code, "no_domain" | "pack_already_set" | "no_default_pack")
}

fn log_skip(project_id: &str, reason: &str) {
    tracing::info!(%project_id, %reason, "no default project pack recorded after hire");
}
