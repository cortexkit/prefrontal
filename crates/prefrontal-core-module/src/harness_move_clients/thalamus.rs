use async_trait::async_trait;
use prefrontal_core_store::runner_head::RunnerHeadBinding;

use super::{model_runner::decode_release, *};

impl Clients {
    /// Thalamus takes the chat from the route's bind identity; the move
    /// operations bind to the old chat and refuse a `session_ref` member.
    async fn thalamus(
        &self,
        binding: &RunnerHeadBinding,
        method: &str,
        params: Value,
    ) -> CallResult<WireReply> {
        self.call(
            THALAMUS,
            BindIdentity::new(&binding.harness, &binding.native_session),
            method,
            params,
        )
        .await
    }

    pub(super) async fn release_thalamus(
        &self,
        binding: &RunnerHeadBinding,
    ) -> CallResult<Answer<Release, Refused>> {
        // Release uses the chat identity, without the head scope that ended.
        decode_release(self.thalamus(binding, "session.release", json!({})).await?)
    }
}

#[async_trait]
impl Thalamus for Clients {
    async fn abort(&self, _: &str, source: &RunnerHeadBinding) -> CallResult<Answer<(), Refused>> {
        decode_abort(
            self.thalamus(source, "harness_move.abort", json!({}))
                .await?,
        )
    }
}

pub(super) fn decode_abort(reply: WireReply) -> CallResult<Answer<(), Refused>> {
    reply.answer_with_refusal(
        |result| {
            result["aborted"]
                .as_bool()
                .map(|_| ())
                .ok_or(CallFailure::UnreadableReply)
        },
        |code| {
            matches!(
                code,
                "harness_move_committed" | "harness_move_past_no_return"
            )
        },
    )
}
