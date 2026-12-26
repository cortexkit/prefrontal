use prefrontal_core_store::hire_request::{HirePlacement, HireRequest};
use serde_json::json;

use crate::agent_identity_relay::RelayFailure;
use crate::manager_runtime::ManagerRuntime;

impl ManagerRuntime {
    /// Pick the default pack of a hired head's project, without letting anyone
    /// wait for it: the hire is done, and its answer doesn't depend on the pack.
    /// Call it once the answer is saved. A stop of the module before the pick
    /// leaves the project without a pack of its own.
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
