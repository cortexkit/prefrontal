use prefrontal_base::import_run::OwnerRequest;
use serde_json::{json, Value};

use super::wire::{management, Result, WireError};
use super::{binding, native_session, pick, Clients};

const COPY_SESSION: &str = "agent_data.copy_session";

impl Clients {
    pub(super) async fn copy_session(&self, req: &OwnerRequest<'_>) -> Result<Value> {
        let pick = pick(req)?;
        let binding = binding(req)?;
        let params = copy_params(
            req.request_key,
            &pick.chat.harness,
            &pick.chat.session,
            &binding.harness,
            native_session(binding)?,
            &pick.folder,
        );
        let reply = self
            .unbound(management("aft"), "op", COPY_SESSION, params)
            .await?;
        decode_done(reply)
    }
}

fn copy_params(
    request_key: &str,
    source_harness: &str,
    source_session: &str,
    target_harness: &str,
    target_session: &str,
    folder: &str,
) -> Value {
    let legacy_harness = if source_harness == "opencode2" {
        "opencode"
    } else {
        "pi"
    };
    json!({
        "request_key": request_key,
        "from": {"harness": legacy_harness, "session": source_session},
        "to": {"harness": target_harness, "session": target_session},
        "folder": folder,
    })
}

fn decode_done(reply: Value) -> Result<Value> {
    let done = &reply["done"];
    if ["undo_files", "undo_entries", "checkpoints"]
        .into_iter()
        .any(|k| !done[k].is_u64())
        || !done["dropped"].is_object()
        || !done["already_done"].is_boolean()
    {
        return Err(WireError::InvalidReply);
    }
    Ok(reply)
}

#[cfg(test)]
mod tests;
