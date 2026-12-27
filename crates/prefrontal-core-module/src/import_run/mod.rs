//! Owner calls for the durable desktop import driver.

mod adopt;
mod aft;
mod install;
mod wire;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Duration;

use prefrontal_base::harness_move::ports::{ListOwner, MoveListRef};
use prefrontal_base::import_run::{
    Driver, OwnerCall, OwnerOutcome, OwnerRequest, Owners, SystemSources,
};
use prefrontal_core_store::import_run::{FrozenPick, ImportBinding};
use serde_json::{json, Value};
use subc_protocol::RouteTarget;

use crate::manager_runtime::ManagerRuntime;

use self::wire::{Result, WireError};

pub(super) const THALAMUS: &str = "thalamus-harness";
pub(super) const BROCA: &str = "broca";
pub(super) const BROCA_MOVE_LIST_PRESET: &str = "head";
const MAGIC_CONTEXT: &str = "magic-context";

impl ManagerRuntime {
    /// Build the driver once and share it between startup, start and retry.
    pub fn import_run_driver(&self) -> Driver {
        Driver::new(
            Arc::clone(&self.store),
            self.assertion_identity_relay(),
            Arc::new(Clients {
                runtime: self.clone(),
            }),
            Arc::new(SystemSources),
        )
    }
}

struct Clients {
    runtime: ManagerRuntime,
}

#[async_trait::async_trait]
impl Owners for Clients {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        if req.call == OwnerCall::Compose {
            return match self.compose(&req).await {
                Ok((binding, reply)) => OwnerOutcome::Done {
                    reply,
                    binding: Some(binding),
                },
                Err(error) => error.outcome(),
            };
        }
        match self.execute(&req).await {
            Ok(reply) => OwnerOutcome::Done {
                reply,
                binding: None,
            },
            Err(error) => error.outcome(),
        }
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        match self.discard_preparation(prepare_id).await {
            Ok(reply) => OwnerOutcome::Done {
                reply,
                binding: None,
            },
            Err(error) => error.outcome(),
        }
    }
}

impl Clients {
    async fn execute(&self, req: &OwnerRequest<'_>) -> Result<Value> {
        use OwnerCall::*;
        match req.call {
            Knowledge | Check | History => self.magic_context(req).await,
            Prepare => self.prepare(req).await,
            ListSources => self.list_sources(req).await,
            Install => self.install(req).await,
            CodeHistory => self.copy_session(req).await,
            FirstView => self.install_view(req).await,
            Record | SyncBinding | HostStart | SessionAdopt | AwaitFirstSend | RegisterSession => {
                self.adopt(req).await
            }
            Compose => unreachable!("compose returns a binding"),
        }
    }

    async fn magic_context(&self, req: &OwnerRequest<'_>) -> Result<Value> {
        let (op, params) = magic_context_request(req)?;
        let reply = self
            .unbound(
                RouteTarget::InternalService {
                    module_id: MAGIC_CONTEXT.into(),
                    service_id: "mc-import/v1".into(),
                },
                "method",
                op,
                params,
            )
            .await?;
        magic_context_reply(req.call, reply)
    }
}

/// An owner that needs longer than one call says when to ask again with the
/// same key. Closing the call doesn't stop its work.
fn still_running(reply: &Value) -> WireError {
    match reply["retry_after_ms"].as_u64() {
        Some(delay) => {
            WireError::Running(Duration::from_millis(delay), reply.get("progress").cloned())
        }
        None => WireError::InvalidReply,
    }
}

fn magic_context_reply(call: OwnerCall, reply: Value) -> Result<Value> {
    match call {
        OwnerCall::Knowledge | OwnerCall::History if reply["state"] == "running" => {
            Err(still_running(&reply))
        }
        OwnerCall::Knowledge if reply["done"].is_object() => Ok(reply),
        OwnerCall::Check if reply["ok"] == true && reply["floor"].is_u64() => Ok(reply),
        OwnerCall::History
            if reply["done"]["view"].is_object() && reply["done"]["tag_checkpoint"].is_u64() =>
        {
            Ok(reply)
        }
        _ => Err(WireError::InvalidReply),
    }
}

fn magic_context_request(req: &OwnerRequest<'_>) -> Result<(&'static str, Value)> {
    let import_id = &req.row.import_id;
    let project_id = &req.row.project_id;
    Ok(match req.call {
        OwnerCall::Knowledge => {
            let mut params = json!({
                "import_id": import_id,
                "project_id": project_id,
                "folders": req.project.roots,
            });
            if !req.project.old_projects.is_empty() {
                params["old_projects"] = json!(req.project.old_projects);
            }
            ("import.project", params)
        }
        OwnerCall::Check if req.row.agent_id.is_none() => (
            "import.check",
            json!({"import_id": import_id, "source": pick(req)?.chat}),
        ),
        OwnerCall::Check => (
            "import.check",
            json!({
                "import_id": import_id,
                "project_id": project_id,
                "agent_id": agent(req)?,
                "source": pick(req)?.chat,
            }),
        ),
        OwnerCall::History => {
            let binding = binding(req)?;
            let session = native_session(binding)?;
            let installed = prior(req, OwnerCall::Install)?;
            let session_ref = if binding.runner_module == BROCA {
                // Model Runner imports onto the bound session without returning its reference.
                prefrontal_base::session_ref::broca(&binding.harness, session)
            } else {
                wire::text(&installed["session_ref_new"])
                    .map_err(|_| WireError::MissingCheckpoint("session_ref_new"))?
                    .to_owned()
            };
            let list = MoveListRef {
                served_by: ListOwner::Destination,
                list: wire::move_list(&installed["list"])?,
            };
            (
                "import.run",
                json!({
                    "import_id": import_id,
                    "project_id": project_id,
                    "agent_id": agent(req)?,
                    "source": pick(req)?.chat,
                    "destination": {
                        "harness": binding.harness,
                        "session": session,
                        "runner": binding.runner_module,
                        "session_ref": session_ref,
                    },
                    "list": list,
                    "floor": prior(req, OwnerCall::Check)?["floor"],
                }),
            )
        }
        _ => unreachable!("not a Magic Context import call"),
    })
}

fn agent<'a>(req: &OwnerRequest<'a>) -> Result<&'a str> {
    req.row
        .agent_id
        .as_deref()
        .ok_or(WireError::MissingCheckpoint("agent id"))
}

fn pick<'a>(req: &OwnerRequest<'a>) -> Result<&'a FrozenPick> {
    req.pick.ok_or(WireError::MissingCheckpoint("pick"))
}

fn binding<'a>(req: &OwnerRequest<'a>) -> Result<&'a ImportBinding> {
    req.row
        .binding
        .as_ref()
        .ok_or(WireError::MissingCheckpoint("binding"))
}

fn native_session(binding: &ImportBinding) -> Result<&str> {
    binding
        .native_session
        .as_deref()
        .ok_or(WireError::MissingCheckpoint("native session"))
}

fn prior<'a>(req: &OwnerRequest<'a>, call: OwnerCall) -> Result<&'a Value> {
    req.row
        .calls
        .get(call.as_str())
        .and_then(|call| call.reply.as_ref())
        .ok_or(WireError::MissingCheckpoint(call.as_str()))
}
