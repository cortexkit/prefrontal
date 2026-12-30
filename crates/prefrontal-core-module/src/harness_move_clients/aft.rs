use super::*;

#[async_trait::async_trait]
impl Aft for Clients {
    async fn copy_session(&self, request: &CodeHistoryRequest) -> CallResult<CodeHistoryCopy> {
        let reply = self
            .call_bytes(
                AFT_MODULE,
                BindIdentity::new(prefrontal_core::MODULE_ID, "harness-move"),
                copy_session_body(request)?,
                options(COPY_SESSION_OP),
            )
            .await?;
        decode_copy_session(reply)
    }
}

pub(super) fn copy_session_body(request: &CodeHistoryRequest) -> CallResult<Vec<u8>> {
    serde_json::to_vec(&json!({"op": COPY_SESSION_OP, "params": request}))
        .map_err(|_| CallFailure::UnreadableReply)
}

/// How AFT up to 0.77.3 refuses a Fonso without a project folder. Those versions
/// are published, so the text is fixed; later ones answer that nothing is left
/// to copy.
const NO_PROJECT_FOLDER: &str = "Folder is not in a registered project.";

pub(super) fn decode_copy_session(reply: WireReply) -> CallResult<CodeHistoryCopy> {
    match reply {
        WireReply::Error(error) if error["code"] == "busy" => Ok(CodeHistoryCopy::Busy),
        // The undo history belongs to the Fonso and not to one of its chats. Both
        // chats of a switch are the same Fonso's, so there is nothing to copy.
        WireReply::Error(error)
            if error["code"] == "agent_boundary"
                || (error["code"] == "invalid_params" && error["message"] == NO_PROJECT_FOLDER) =>
        {
            Ok(CodeHistoryCopy::Done {
                undo_files: 0,
                undo_entries: 0,
                checkpoints: 0,
                dropped: Default::default(),
                already_done: true,
            })
        }
        reply => parse(reply.result()?),
    }
}
