use async_trait::async_trait;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde::Deserialize;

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
    async fn freeze(&self, _: &str, source: &RunnerHeadBinding) -> CallResult<Freeze> {
        decode_freeze(
            self.thalamus(source, "harness_move.freeze", json!({}))
                .await?,
        )
    }

    async fn translate(
        &self,
        _: &str,
        source: &RunnerHeadBinding,
        request: &TranslateRequest,
    ) -> CallResult<Answer<Translation, TranslateRefusal>> {
        decode_translate(
            self.thalamus(source, "harness_move.translate", value(request)?)
                .await?,
            &request.to,
        )
    }

    async fn abort(&self, _: &str, source: &RunnerHeadBinding) -> CallResult<Answer<(), Refused>> {
        decode_abort(
            self.thalamus(source, "harness_move.abort", json!({}))
                .await?,
        )
    }

    async fn install_view(
        &self,
        _: &str,
        source: &RunnerHeadBinding,
        session_id_new: &str,
        request: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>> {
        let mut params = value(request)?;
        params["session_id_new"] = json!(session_id_new);
        decode_install_view(
            self.thalamus(source, "harness_move.install_view", params)
                .await?,
        )
    }

    async fn release_source(
        &self,
        _: &str,
        source: &RunnerHeadBinding,
    ) -> CallResult<Answer<Release, Refused>> {
        self.release_thalamus(source).await
    }
}

pub(super) fn decode_freeze(reply: WireReply) -> CallResult<Freeze> {
    let result = reply.result()?;
    if result["frozen"].as_bool() != Some(true) {
        return Err(CallFailure::UnreadableReply);
    }
    // The blocker is diagnostic; malformed detail must not turn a busy reply
    // into a failed freeze.
    match result["busy"].as_bool() {
        Some(true) => {
            let paused = &result["paused"];
            let reason = paused.as_str().or_else(|| paused["reason"].as_str());
            let blocker = match reason {
                Some("account_limit" | crate::llm_runner_consumer::SPEND_CHECK) => {
                    let code = reason.unwrap();
                    let text = if code == "account_limit" {
                        "waits until its model account has quota again"
                    } else {
                        crate::llm_runner_consumer::SPEND_CHECK_PAUSE_LABEL
                    };
                    Some(
                        prefrontal_core_store::runner_head::switch_harness::app::FreezeBlocker {
                            code: code.into(),
                            text: text.into(),
                            run_id: None,
                            tool: None,
                            call_id: None,
                            since_ms: None,
                        },
                    )
                }
                _ => result
                    .get("blocker")
                    .and_then(|blocker| serde_json::from_value(blocker.clone()).ok()),
            };
            Ok(Freeze::Busy(blocker))
        }
        Some(false) => Ok(Freeze::Frozen),
        None => Err(CallFailure::UnreadableReply),
    }
}

pub(super) fn decode_translate(
    reply: WireReply,
    to: &str,
) -> CallResult<Answer<Translation, TranslateRefusal>> {
    #[derive(Deserialize)]
    struct Translated {
        session_id_new: String,
        session_ref_new: String,
        list: Value,
    }

    use TranslateRefusal::*;
    reply.answer(
        |result| {
            if to == BROCA {
                let file: ExportFile = parse(result)?;
                if [
                    &file.source.harness,
                    &file.source.session,
                    &file.source.path,
                    &file.source.sha256,
                    &file.source_map.path,
                    &file.source_map.sha256,
                ]
                .iter()
                .any(|field| field.is_empty())
                {
                    return Err(CallFailure::UnreadableReply);
                }
                Ok(Translation::Broca(file))
            } else {
                let Translated {
                    session_id_new,
                    session_ref_new,
                    list,
                } = parse(result)?;
                if session_id_new.is_empty() || session_ref_new.is_empty() {
                    return Err(CallFailure::UnreadableReply);
                }
                Ok(Translation::Thalamus {
                    session_id_new,
                    session_ref_new,
                    list: move_list(list)?,
                })
            }
        },
        |code| {
            Some(match code {
                "harness_move_newer_message" => NewerMessage,
                "session_moving" => SessionMoving,
                "session_busy" => SessionBusy,
                "harness_move_newest_has_tools" => NewestHasTools,
                "harness_move_newest_not_standalone" => NewestNotStandalone,
                "harness_move_destination_not_fresh" => DestinationNotFresh,
                "harness_move_not_supported" => NotSupported,
                "harness_move_not_frozen" => NotFrozen,
                "invalid_params" => InvalidParams,
                _ => return None,
            })
        },
    )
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

pub(super) fn decode_install_view(reply: WireReply) -> CallResult<Answer<(), Refused>> {
    reply.answer_with_refusal(
        |result| {
            (result["installed"].as_bool() == Some(true))
                .then_some(())
                .ok_or(CallFailure::UnreadableReply)
        },
        |code| {
            matches!(
                code,
                "harness_move_install_view_defect"
                    | "harness_move_served_by_destination"
                    | "tag_checkpoint_mismatch"
            )
        },
    )
}
