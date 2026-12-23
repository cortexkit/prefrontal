use prefrontal_core_store::hire_request::{HirePlacement, HireRequest};
use serde_json::json;

use crate::agent_identity_relay::RelayFailure;
use crate::manager_runtime::ManagerRuntime;

impl ManagerRuntime {
    pub(super) async fn seed_hire_default_pack(&self, request: &HireRequest) {
        let HirePlacement::Head(project_id) = &request.placement else {
            return;
        };
        // A crash before the hire reply is saved can replay this call. Entorhinal
        // caches the reply under the derived key and never replaces an existing pack.
        let result = self
            .assertion_identity_relay()
            .call(
                "project.set_default_pack",
                json!({
                    "request_key": format!("hire-default-pack:{}", request.request_key),
                    "project_id": project_id,
                }),
            )
            .await;
        match result {
            Ok(reply) => {
                if let Some(reason) = reply["reason"].as_str().filter(|reason| is_skip(reason)) {
                    log_skip(project_id, reason);
                }
            }
            Err(RelayFailure::Refused(error) | RelayFailure::VerifiedEntorhinalRefusal(error))
                if is_skip(&error.code) =>
            {
                log_skip(project_id, &error.code);
            }
            Err(error) => {
                tracing::warn!(%project_id, ?error, "could not seed hired head's project pack")
            }
        }
    }
}

fn is_skip(code: &str) -> bool {
    matches!(code, "no_domain" | "pack_already_set" | "no_default_pack")
}

fn log_skip(project_id: &str, reason: &str) {
    tracing::info!(%project_id, %reason, "no default project pack recorded after hire");
}
