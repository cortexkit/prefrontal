use super::*;

#[async_trait::async_trait]
impl Aft for Clients {
    async fn copy_session(&self, request: &CodeHistoryRequest) -> CallResult<CodeHistoryCopy> {
        let reply = self
            .call_bytes(
                AFT_MODULE,
                BindIdentity::new(prefrontal_core::MODULE_ID, "harness-move"),
                copy_session_body(request)?,
            )
            .await?;
        decode_copy_session(reply)
    }
}

pub(super) fn copy_session_body(request: &CodeHistoryRequest) -> CallResult<Vec<u8>> {
    serde_json::to_vec(&json!({"op": COPY_SESSION_OP, "params": request}))
        .map_err(|_| CallFailure::UnreadableReply)
}

pub(super) fn decode_copy_session(reply: WireReply) -> CallResult<CodeHistoryCopy> {
    match reply {
        WireReply::Error(error) if error["code"] == "busy" => Ok(CodeHistoryCopy::Busy),
        reply => parse(reply.result()?),
    }
}
