use std::sync::Arc;

use prefrontal_core_module::manager_runtime::ManagerRuntime;
use serde_json::{json, Value};

/// `ask.prompt_campaign` answers a parked spec-campaign question (an ask the
/// campaign raised to its owning agent and waits on) whose chosen option refires
/// the campaign with a `specRefire` request, not a rendered reply, because the
/// refire runs on the manager rather than inside store dispatch. Every caller of
/// the op runs it here: this wire handler and core's own calls on behalf of a
/// head hosted on a runner or a head's program (`core_op`). So the answer is
/// never dropped. A failed refire still answers as handled, with the error as its
/// text, so the ask stays open.
pub(super) async fn finish_spec_refire(manager: &Arc<ManagerRuntime>, result: Value) -> Value {
    let Some(request) = result.get("specRefire").cloned() else {
        return result;
    };
    match manager
        .campaign()
        .refire_spec_parked_answer(manager.owned_campaign_ports(), request)
        .await
    {
        Ok(reply) => reply,
        Err(error) => {
            json!({"handled": true, "rendered_text": format!("Error: [{}] {}", error.code, error.message)})
        }
    }
}
