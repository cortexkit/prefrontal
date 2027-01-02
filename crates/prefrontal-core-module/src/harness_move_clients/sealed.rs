//! The calls of a switch that leaves a chat's closed messages in sealed parts.
//!
//! Every runner module takes the same calls, so none is named here: the chat or
//! the binding says which module a call goes to.

use async_trait::async_trait;
use cortexkit_role_llm_runner::{
    capabilities::SEALED_HISTORY,
    describe::check_describe,
    errors,
    harness_move::{Model, FORMAT},
    read::HeadMeta,
    sealed::{
        ExportAnswer, ExportRequest, FreezeAnswer, FreezeDestination, FreezeRequest,
        FreezeSealedRequest, ImportPackage, ImportReply, ImportRequest as WireImport, LeaveAnswer,
        LeaveRequest, SealedParts,
    },
};
use prefrontal_base::{
    harness_move::sealed::{stored_parts, wire_parts},
    runner_head::declares_group,
};
use prefrontal_core_store::restored::{RestoreAbortAnswer, RestoreChatRoute};
use prefrontal_core_store::runner_head::switch_harness::app::FreezeBlocker;

use super::*;
use super::{RestoreChatHead as Head, RestoreChatRunner as Runner};
use crate::llm_runner_consumer::refusal_rule;

const OP_INSTALL_VIEW: &str = "session.install_view";
const OP_DESCRIBE: &str = "role.describe";
const OP_HEAD: &str = "session.head";

pub(crate) async fn read_recovery_chat(
    runtime: std::sync::Arc<crate::manager_runtime::ManagerRuntime>,
    runner: &str,
    harness: &str,
    session: &str,
    method: &'static str,
    params: Value,
) -> Result<Value, subc_protocol::ErrorBody> {
    let clients = Clients { runtime };
    let chat = Chat {
        runner: runner.into(),
        harness: harness.into(),
        session: session.into(),
    };
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        clients.sealed_call(&chat, method, params),
    )
    .await
    .map_err(|_| {
        subc_protocol::ErrorBody::new(
            "follow_newest_runner_timeout",
            "the chat's program didn't answer in time",
        )
    })?
    .map_err(|_| {
        subc_protocol::ErrorBody::new(
            "follow_newest_runner_unreachable",
            "the chat's program can't be reached",
        )
    })?;
    match reply {
        WireReply::Result(result) => Ok(result),
        WireReply::Error(error) => Err(serde_json::from_value(error).unwrap_or_else(|_| {
            subc_protocol::ErrorBody::new(
                "follow_newest_runner_reply_unreadable",
                "the chat's program gave an answer that can't be read",
            )
        })),
    }
}

impl Clients {
    async fn restore_call(
        &self,
        route: &RestoreChatRoute,
        op: &'static str,
        params: Value,
    ) -> Option<WireReply> {
        let chat = Chat {
            runner: route.runner.clone().unwrap_or_else(|| {
                prefrontal_base::harness_move::start::runner_module(&route.harness).into()
            }),
            harness: route.harness.clone(),
            session: route.session.clone(),
        };
        tokio::time::timeout(Duration::from_secs(5), self.sealed_call(&chat, op, params))
            .await
            .ok()?
            .ok()
    }
}

#[async_trait]
impl Runner for Clients {
    async fn head(&self, route: &RestoreChatRoute) -> Option<Head> {
        match self.restore_call(route, OP_HEAD, json!({})).await? {
            WireReply::Result(result)
                if serde_json::from_value::<HeadMeta>(result.clone()).is_ok() =>
            {
                Some(Head::Present)
            }
            WireReply::Error(error) => match error.get("code")?.as_str()? {
                "session_unknown" => Some(Head::Unknown),
                "session_left" | "session_not_frozen" => Some(Head::Present),
                _ => None,
            },
            _ => None,
        }
    }

    async fn leave(&self, route: &RestoreChatRoute, id: &str, key: &str) -> bool {
        match self
            .restore_call(
                route,
                ops::SEALED_HISTORY_LEAVE,
                json!({"move_id":id,"request_key":key}),
            )
            .await
        {
            Some(WireReply::Result(result)) => {
                serde_json::from_value::<LeaveAnswer>(result).is_ok()
            }
            Some(WireReply::Error(error)) => error["code"] == "session_unknown",
            _ => false,
        }
    }

    async fn abort(
        &self,
        route: &RestoreChatRoute,
        id: &str,
        key: &str,
    ) -> Option<RestoreAbortAnswer> {
        match self
            .restore_call(
                route,
                ops::HARNESS_MOVE_ABORT,
                json!({"move_id":id,"request_key":key}),
            )
            .await?
        {
            WireReply::Result(result) if !id.starts_with("restore:") && result.is_object() => {
                Some(RestoreAbortAnswer::NothingHeld)
            }
            WireReply::Result(result) => {
                let result = result.as_object()?;
                match (result.len(), result.get("lifted").and_then(Value::as_str)) {
                    (0, _) => Some(RestoreAbortAnswer::NothingHeld),
                    (1, Some("frozen")) => Some(RestoreAbortAnswer::Frozen),
                    (1, Some("left")) => Some(RestoreAbortAnswer::Left),
                    _ => None,
                }
            }
            WireReply::Error(error) if error["code"] == "session_unknown" => {
                Some(RestoreAbortAnswer::SessionUnknown)
            }
            _ => None,
        }
    }
}

impl Clients {
    /// Call a chat on its own route. The old chat and a session that is dropped
    /// answer there without the head's scope, which may have moved on already.
    async fn sealed_call(
        &self,
        chat: &Chat,
        method: &'static str,
        params: Value,
    ) -> CallResult<WireReply> {
        self.call(
            &chat.runner,
            BindIdentity::new(&chat.harness, &chat.session),
            method,
            params,
        )
        .await
        .inspect(|reply| log_refusal(&chat.runner, method, reply))
    }

    /// Call the new session on the route of its staged binding.
    async fn sealed_staged_call(
        &self,
        move_id: &str,
        chat: &Chat,
        method: &'static str,
        params: Value,
    ) -> CallResult<WireReply> {
        self.call_staged(move_id, chat, method, params)
            .await
            .inspect(|reply| log_refusal(&chat.runner, method, reply))
    }
}

#[async_trait]
impl SealedRunner for Clients {
    async fn end_account_wait(
        &self,
        switch_id: &str,
        source: &RunnerHeadBinding,
    ) -> CallResult<bool> {
        self.runtime
            .end_account_wait(&source.agent_id, Some((switch_id, source)), false)
            .await
            .map_err(|error| CallFailure::OwnerRefused {
                code: error.code,
                message: error.message,
            })
    }

    async fn sealed_stores(&self, runner: &str, harness: &str) -> CallResult<Option<SealedStores>> {
        // The bind's harness selects the description, also without a session.
        let reply = self
            .call(
                runner,
                BindIdentity::new(harness, "prefrontal-switch-describe"),
                OP_DESCRIBE,
                json!({}),
            )
            .await?;
        decode_stores(reply)
    }

    async fn chat_sealing(&self, source: &RunnerHeadBinding) -> CallResult<ChatSealing> {
        decode_chat_sealing(self.sealed_call(&source.into(), OP_HEAD, json!({})).await?)
    }

    async fn freeze_sealed(
        &self,
        source: &RunnerHeadBinding,
        request: &SealedFreezeRequest,
    ) -> CallResult<Answer<SealedFreeze, Refused>> {
        let params = freeze_params(request)?;
        decode_freeze(
            self.sealed_call(&source.into(), ops::HARNESS_MOVE_FREEZE, params)
                .await?,
        )
    }

    async fn export_sealed(
        &self,
        source: &RunnerHeadBinding,
        request: &SealedExportRequest,
    ) -> CallResult<Answer<MovePackage, Refused>> {
        let params = export_params(request)?;
        decode_export(
            &source.runner_module,
            self.sealed_call(&source.into(), ops::HARNESS_MOVE_EXPORT, params)
                .await?,
        )
    }

    async fn import_sealed(
        &self,
        request: &SealedImportRequest,
    ) -> CallResult<Answer<SealedImport, Refused>> {
        let destination = Chat {
            harness: request.to.harness.clone(),
            session: request.session_name.clone(),
            runner: request.runner.clone(),
        };
        let params = import_params(request)?;
        decode_import(
            self.sealed_staged_call(
                &request.move_id,
                &destination,
                ops::HARNESS_MOVE_IMPORT,
                params,
            )
            .await?,
        )
    }

    async fn abort_sealed(
        &self,
        chat: &Chat,
        request: &SealedMoveCall,
    ) -> CallResult<Answer<(), Refused>> {
        decode_abort(
            self.sealed_call(chat, ops::HARNESS_MOVE_ABORT, value(request)?)
                .await?,
        )
    }

    async fn install_sealed_view(
        &self,
        switch_id: &str,
        destination: &Chat,
        request: &InstallViewRequest,
    ) -> CallResult<Answer<(), Refused>> {
        decode_install_view(
            self.sealed_staged_call(switch_id, destination, OP_INSTALL_VIEW, value(request)?)
                .await?,
        )
    }

    async fn release_package(
        &self,
        source: &RunnerHeadBinding,
        package_id: &str,
    ) -> CallResult<Answer<(), Refused>> {
        decode_abort(
            self.sealed_call(
                &source.into(),
                ops::HARNESS_MOVE_RELEASE_PACKAGE,
                json!({ "package_id": package_id }),
            )
            .await?,
        )
    }

    async fn leave(
        &self,
        source: &RunnerHeadBinding,
        request: &SealedMoveCall,
    ) -> CallResult<Answer<(), Refused>> {
        decode_leave(
            self.sealed_call(
                &source.into(),
                ops::SEALED_HISTORY_LEAVE,
                leave_params(request)?,
            )
            .await?,
        )
    }
}

/// `None` for a runner that doesn't declare the group. One that declares it but
/// describes itself wrongly is an error and never "no": the switch would copy a
/// long chat, or refuse one that depends on its parts, because of a defect.
pub(super) fn decode_stores(reply: WireReply) -> CallResult<Option<SealedStores>> {
    let describe = reply.result()?;
    let declared =
        declares_group(&describe, SEALED_HISTORY) || !describe["sealed_history"].is_null();
    if !declared {
        return Ok(None);
    }
    let describe = check_describe(&describe).map_err(|problems| {
        tracing::warn!(
            ?problems,
            "a runner that seals history describes itself wrongly"
        );
        CallFailure::UnreadableReply
    })?;
    Ok(describe.sealed_history.map(|member| SealedStores {
        store: member.store,
        reads: member.reads,
        formats: member.formats,
    }))
}

/// A runner that refuses the read can't tell. The daemon's own refusal says only
/// that the runner wasn't reached, so it stays an error.
pub(super) fn decode_chat_sealing(reply: WireReply) -> CallResult<ChatSealing> {
    match reply {
        WireReply::Result(head) => {
            let blocked = &head["seal_blocked"];
            let reason = blocked["reason"].as_str().map(str::to_owned);
            if let Some(reason) = &reason {
                let message = blocked["message"].as_str();
                tracing::info!(reason, message, "the chat's older messages can't be sealed");
            }
            Ok(ChatSealing {
                blocked: reason,
                formats: parse::<HeadMeta>(head)?.sealed_formats,
            })
        }
        WireReply::Error(error) => {
            let Refused { code, message } = refusal_body(&error)?;
            if refusal_rule::daemon_route_refusal("", &code) {
                return Err(CallFailure::route_refused(code, message));
            }
            Ok(ChatSealing::default())
        }
    }
}

/// The contract's requests name a model by provider and model only. The chosen
/// variant is part of the plan that the new session is started with.
fn wire_model(model: &Value) -> CallResult<Model> {
    Ok(Model::new(
        text(&model["provider"])?.into(),
        text(&model["model"])?.into(),
    ))
}

pub(super) fn freeze_params(request: &SealedFreezeRequest) -> CallResult<Value> {
    let mut freeze = FreezeRequest::new(&request.move_id, &request.request_key);
    freeze.sealed = Some(FreezeSealedRequest::new(
        FreezeDestination::new(&request.to.harness, wire_model(&request.to.model)?),
        request.input_limit,
    ));
    value(freeze)
}

pub(super) fn export_params(request: &SealedExportRequest) -> CallResult<Value> {
    let mut export = ExportRequest::new(
        request.move_id.clone(),
        request.through_mid.clone(),
        request.reader.clone(),
        request.request_key.clone(),
    );
    export.sealed = true;
    value(export)
}

pub(super) fn import_params(request: &SealedImportRequest) -> CallResult<Value> {
    let package = &request.package;
    let mut import = WireImport::new(
        ImportPackage::new(
            package.runner_module.clone(),
            package.package_id.clone(),
            package.bytes,
            package.sha256.clone(),
        ),
        request.move_id.clone(),
        request.to.harness.clone(),
        wire_model(&request.to.model)?,
        request.request_key.clone(),
    );
    import.session_name = Some(request.session_name.clone());
    import.sealed = Some(SealedParts::new(wire_parts(&request.parts)));
    value(import)
}

pub(super) fn leave_params(request: &SealedMoveCall) -> CallResult<Value> {
    value(LeaveRequest::new(&request.move_id, &request.request_key))
}

pub(super) fn decode_freeze(reply: WireReply) -> CallResult<Answer<SealedFreeze, Refused>> {
    const FINAL: &[&str] = &[
        errors::SEALED_HISTORY_REQUIRED,
        errors::SEALED_HISTORY_UNAVAILABLE,
    ];
    if let WireReply::Error(error) = &reply {
        let detail = &error["detail"];
        if error["code"] == errors::SEALED_HISTORY_UNAVAILABLE
            && detail["reason"] == NOT_ENOUGH_SPACE
        {
            if let Some(needed_bytes) = detail["needed_bytes"].as_u64() {
                return Ok(Answer::Accepted(SealedFreeze::NoSpace {
                    free_bytes: detail["free_bytes"].as_u64(),
                    needed_bytes,
                }));
            }
        }
    }
    answer(reply, FINAL, |mut result| {
        // The runner can report `size` before our version of FreezeAnswer knows it.
        let size = result
            .get_mut("sealed")
            .and_then(Value::as_object_mut)
            .and_then(|sealed| sealed.remove("size"))
            .and_then(|size| size.as_u64());
        let freeze: FreezeAnswer = parse(result)?;
        match (freeze.idle, freeze.sealing, freeze.sealed) {
            (false, Some(sealing), _) => Ok(SealedFreeze::Sealing {
                done: sealing.done,
                total: sealing.total,
            }),
            (false, None, _) => Ok(match freeze.paused {
                Some(reason) if !passes_while_frozen(&reason) => SealedFreeze::Paused(reason),
                reason => SealedFreeze::Busy(reason.map(paused_blocker)),
            }),
            (true, None, None) => Ok(SealedFreeze::Frozen {
                history: None,
                formats: None,
            }),
            (true, None, Some(sealed)) => {
                let through = freeze.through.ok_or(CallFailure::UnreadableReply)?;
                Ok(SealedFreeze::Frozen {
                    history: Some(SealedHistory {
                        parts: stored_parts(sealed.parts),
                        fits: sealed.fits,
                        size,
                        through: NewestMessage {
                            mid: through.mid,
                            source_entry: through.source_entry,
                        },
                    }),
                    formats: sealed.formats,
                })
            }
            // Still sealing means not frozen, so it can't be idle as well.
            (true, Some(_), _) => Err(CallFailure::UnreadableReply),
        }
    })
}

/// Runners still name two pauses that end by themselves, also while the chat is
/// frozen. Every other pause waits for the person.
fn passes_while_frozen(reason: &str) -> bool {
    matches!(reason, "concurrency_full" | "restart")
}

/// What the person sees while a paused turn keeps the switch waiting.
fn paused_blocker(reason: String) -> FreezeBlocker {
    FreezeBlocker {
        text: format!("The Fonso's turn is paused ({reason})."),
        code: reason,
        run_id: None,
        tool: None,
        call_id: None,
        since_ms: None,
    }
}

pub(super) fn decode_export(
    runner_module: &str,
    reply: WireReply,
) -> CallResult<Answer<MovePackage, Refused>> {
    const FINAL: &[&str] = &[
        errors::SEALED_HISTORY_REQUIRED,
        errors::HARNESS_MOVE_SOURCE_ADVANCED,
        errors::HARNESS_MOVE_ENTRY_UNNUMBERED,
    ];
    answer(reply, FINAL, |result| {
        let export: ExportAnswer = parse(result)?;
        if export.format != FORMAT || export.package_id.is_empty() || !is_sha256(&export.sha256) {
            return Err(CallFailure::UnreadableReply);
        }
        Ok(MovePackage {
            runner_module: runner_module.into(),
            package_id: export.package_id,
            bytes: export.bytes,
            sha256: export.sha256,
        })
    })
}

pub(super) fn decode_import(reply: WireReply) -> CallResult<Answer<SealedImport, Refused>> {
    const FINAL: &[&str] = &[
        // More than a day passed since the export, or the runner lost the
        // package. Nothing is committed yet, so stopping is safe and the person
        // can start the switch again.
        errors::HARNESS_MOVE_PACKAGE_GONE,
        errors::HARNESS_MOVE_PACKAGE_INVALID,
        errors::SEALED_PART_UNREADABLE,
        errors::HARNESS_MOVE_NUMBERING_DIFFERS,
        errors::MESSAGE_ID_REPEATED,
        // Not in the contract: Third-Party Harnesses' own.
        "harness_move_newest_not_standalone",
    ];
    answer(reply, FINAL, |result| {
        let import: ImportReply = parse(result)?;
        if import.session_id_new.is_empty() || import.session_ref_new.is_empty() {
            return Err(CallFailure::UnreadableReply);
        }
        Ok(SealedImport {
            session_id_new: import.session_id_new,
            session_ref_new: import.session_ref_new,
            list: match import.list {
                Some(list) => Some(move_list(value(list)?)?),
                None => None,
            },
        })
    })
}

/// A final refusal of the abort stops at once: repeating the call can't thaw the
/// chat, and somebody has to look at it. The answer to dropping a package has
/// the same form and is read here too.
pub(super) fn decode_abort(reply: WireReply) -> CallResult<Answer<(), Refused>> {
    undo_answer(reply, |result| {
        result
            .is_object()
            .then_some(())
            .ok_or(CallFailure::UnreadableReply)
    })
}

pub(super) fn decode_leave(reply: WireReply) -> CallResult<Answer<(), Refused>> {
    undo_answer(reply, |result| parse::<LeaveAnswer>(result).map(drop))
}

pub(super) fn decode_install_view(reply: WireReply) -> CallResult<Answer<(), Refused>> {
    const FINAL: &[&str] = &[
        "install_view_refused",
        "tag_checkpoint_mismatch",
        "cut_before_move",
    ];
    answer(reply, FINAL, model_runner::installed_view)
}

/// Read the answer of a call that moves the switch forward.
///
/// A refusal is one of three. The contract says the same request may succeed
/// later: that is a transport failure under the owner's code, which the driver
/// repeats. The contract names the refusal for this call and it is final: it is
/// a `Refused`, which also tells the cleanup that the call did nothing. Any other
/// code stops the switch, and proves nothing about what the call did.
fn answer<T>(
    reply: WireReply,
    finals: &[&str],
    accepted: impl FnOnce(Value) -> CallResult<T>,
) -> CallResult<Answer<T, Refused>> {
    const EVERY_CALL: &[&str] = &[
        errors::INVALID_PARAMS,
        errors::HARNESS_MOVE_NOT_PERMITTED,
        errors::HARNESS_MOVE_KEY_REUSED,
        errors::HARNESS_MOVE_UNSUPPORTED,
    ];
    match later(&reply)? {
        Some(failure) => Err(failure),
        None => reply.answer_with_refusal(accepted, |code| {
            EVERY_CALL.contains(&code) || finals.contains(&code)
        }),
    }
}

/// Like [`answer`], for the calls that end or undo something. None of their
/// refusals may pass for done, so every final one stops the switch.
fn undo_answer(
    reply: WireReply,
    accepted: impl FnOnce(Value) -> CallResult<()>,
) -> CallResult<Answer<(), Refused>> {
    match later(&reply)? {
        Some(failure) => Err(failure),
        None => reply.answer_with_refusal(accepted, |_| false),
    }
}

/// The failure of a refused call that the same request may still pass later.
fn later(reply: &WireReply) -> CallResult<Option<CallFailure>> {
    let WireReply::Error(error) = reply else {
        return Ok(None);
    };
    let Refused { code, message } = refusal_body(error)?;
    // The daemon answers for a module it can't reach. The call may have got
    // through before that.
    let unreachable = refusal_rule::daemon_route_refusal("", &code);
    let refused = errors::is_retryable_with_detail(&code, error.get("detail"));
    Ok((unreachable || refused).then_some(CallFailure::Transport {
        code: if unreachable {
            "route_open_refused"
        } else {
            "refused_for_now"
        },
        owner_code: Some(code),
        message,
        before_dispatch: !unreachable,
    }))
}

/// The switch keeps a refusal's code and message. The detail says what exactly
/// was wrong, for example which rule a package broke, so keep it in the log.
fn log_refusal(module: &str, method: &str, reply: &WireReply) {
    if let WireReply::Error(error) = reply {
        tracing::warn!(module, method, %error, "a runner refused a call of a sealed switch");
    }
}
