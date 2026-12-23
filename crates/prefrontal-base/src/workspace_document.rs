//! Read workspace guidance using Entorhinal's enumerated workspace roots and
//! core's agent prompt parser, never a root inferred from project directories.

use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;

use crate::op_error::ManagerOpError;
use crate::persona::workspace_prompt::{self, WorkspaceRootLookup};
use crate::projects_consumer::SharedProjectsConsumer;

pub const OP: &str = "persona.workspace_document";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    workspace_id: String,
}

pub fn unauthorized() -> ManagerOpError {
    ManagerOpError {
        code: "unauthorized_caller",
        message: "Only Magic Context, on its management route, or the operator on this computer can read a workspace's document.".into(),
    }
}

pub fn authorize(
    principal: Option<&Principal>,
    management_route: bool,
    local_operator: bool,
) -> Result<(), ManagerOpError> {
    if local_operator
        || (management_route
            && matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "magic-context"))
    {
        Ok(())
    } else {
        Err(unauthorized())
    }
}

pub async fn read(
    projects: &SharedProjectsConsumer,
    params: Value,
) -> Result<Value, ManagerOpError> {
    let invalid = || ManagerOpError {
        code: "invalid_params",
        message: "Send only workspace_id, the Entorhinal workspace id; it can't be blank.".into(),
    };
    let params: Params = serde_json::from_value(params).map_err(|_| invalid())?;
    if params.workspace_id.trim().is_empty() {
        return Err(invalid());
    }
    let refreshed = workspace_prompt::refresh_index(projects).await;
    let root = match workspace_prompt::workspace_root_for_workspace(&params.workspace_id) {
        WorkspaceRootLookup::Known(Some(root)) => root,
        WorkspaceRootLookup::Known(None) => {
            return Ok(json!({"state": "no_root", "workspace_id": params.workspace_id}));
        }
        WorkspaceRootLookup::Unknown if refreshed => {
            return Err(ManagerOpError {
                code: "unknown_workspace",
                message: "Entorhinal has no workspace with this id. Core checked a workspace list read in the last minute.".into(),
            });
        }
        WorkspaceRootLookup::Unknown => {
            return Err(ManagerOpError {
                code: "workspace_index_unavailable",
                message: "Core can't read Entorhinal's workspace list right now, so it can't tell whether this workspace exists. Try again in a minute.".into(),
            });
        }
    };
    Ok(match workspace_prompt::load_workspace_document(&root) {
        Ok(Some(document)) => {
            let mut audience: Vec<_> = document.audience.iter().map(|name| name.as_str()).collect();
            audience.sort_unstable();
            json!({
                "state": "served", "workspace_id": params.workspace_id, "root": root,
                "digest": document.digest, "audience": audience, "body": document.body,
            })
        }
        Ok(None) => json!({"state": "no_file", "workspace_id": params.workspace_id, "root": root}),
        Err(refusal) => json!({
            "state": "refused", "workspace_id": params.workspace_id, "root": root,
            "code": refusal.code(), "message": refusal.message(),
        }),
    })
}
