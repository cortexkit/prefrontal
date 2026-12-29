use async_trait::async_trait;
use cortexkit_role_compaction::{move_list, COMPACTION_SEALED_HISTORY_PROVIDES};
use prefrontal_base::{
    catalog_follower::read_daemon_catalog_modules, llm_runner_consumer::DrainedSubscription,
};

use super::*;

fn identity() -> BindIdentity {
    BindIdentity::new(prefrontal_core::MODULE_ID, "harness-move")
}

impl Clients {
    async fn magic_context(&self, method: &str, params: Value) -> CallResult<WireReply> {
        self.call(MAGIC_CONTEXT, identity(), method, params).await
    }
}

#[async_trait]
impl MagicContext for Clients {
    async fn follows_sealed_history(&self) -> CallResult<bool> {
        let modules = read_daemon_catalog_modules(
            self.runtime.connection_file(),
            &self.runtime.catalog_consumer(),
        )
        .await
        .map_err(|error| CallFailure::transport("catalog_unread", error.message, true))?;
        provides_sealed_history(&modules)
    }

    async fn wrapup_start(
        &self,
        switch_id: &str,
        chat: &Chat,
    ) -> CallResult<Answer<WrapUpStart, WrapUpRefusal>> {
        decode_wrapup_start(
            self.magic_context("wrapup.start", json!({"switch_id":switch_id, "chat":chat}))
                .await?,
        )
    }

    async fn summarizer_watch(&self, _: &str, chat: &Chat) -> CallResult<Box<dyn SummarizerWatch>> {
        let consumer = self.connect().await?;
        let subscription = tokio::time::timeout(
            CALL_TIMEOUT,
            prefrontal_base::route_open::subscribe(
                &consumer,
                target(MAGIC_CONTEXT),
                identity(),
                body("summarizer.watch", json!({"chat":chat}))?,
                Default::default(),
            ),
        )
        .await
        .map_err(|_| {
            CallFailure::transport("timeout", "subscribing to summarizer timed out", false)
        })?
        .map_err(subscription_failure)?;
        Ok(Box::new(Watch {
            chat: chat.clone(),
            stream: DrainedSubscription::spawn(subscription, None, chat.session.clone())
                .with_consumer(consumer),
        }))
    }

    async fn summarizer_read(&self, _: &str, chat: &Chat) -> CallResult<SummarizerRead> {
        decode_summarizer_read(
            self.magic_context("summarizer.read", json!({"chat":chat}))
                .await?,
        )
    }

    async fn move_check(&self, request: &MoveRequest) -> CallResult<MoveCheck> {
        decode_move_check(self.magic_context("move.check", value(request)?).await?)
    }

    async fn move_run(&self, request: &MoveRequest) -> CallResult<MoveRun> {
        decode_move_run(self.magic_context("move.run", value(request)?).await?)
    }
}

/// Read the capability from Magic Context's entry in the daemon's catalog. A
/// module that is away, for example because it restarts, declared nothing: that
/// is a failure and never "no".
pub(super) fn provides_sealed_history(modules: &[Value]) -> CallResult<bool> {
    let module = modules
        .iter()
        .find(|module| module["module_id"] == MAGIC_CONTEXT)
        .ok_or_else(|| {
            CallFailure::transport("module_absent", "Magic Context isn't running", true)
        })?;
    Ok(module["capabilities"]["provides"]
        .as_array()
        .is_some_and(|provides| {
            provides
                .iter()
                .any(|capability| capability == COMPACTION_SEALED_HISTORY_PROVIDES)
        }))
}

/// Why Magic Context can't take over a list whose first entry follows sealed
/// parts. It refuses before it writes anything.
fn refuses_the_list(code: &str) -> bool {
    matches!(
        code,
        move_list::LIST_VERSION_UNSUPPORTED
            | move_list::LIST_UNREADABLE
            | move_list::SOURCE_INCOMPLETE
            | move_list::VIEW_MISMATCH
            | move_list::BORDER_PAST_CUT
            | move_list::BORDER_MISMATCH
            | move_list::MESSAGE_ID_REPEATED
            | move_list::FIRST_VIEW_INVALID
            | move_list::FIRST_REQUEST_TOO_LARGE
    )
}

struct Watch {
    chat: Chat,
    stream: DrainedSubscription,
}

#[async_trait]
impl SummarizerWatch for Watch {
    async fn next(&mut self) -> CallResult<bool> {
        while let Some(bytes) = self.stream.events().recv().await {
            let hint = WireReply::decode(&bytes)?.result()?;
            let chat = &hint["chat"];
            let identity = (
                text(&chat["harness"])?,
                text(&chat["session"])?,
                text(&chat["runner"])?,
            );
            if identity
                == (
                    self.chat.harness.as_str(),
                    self.chat.session.as_str(),
                    self.chat.runner.as_str(),
                )
            {
                return Ok(true);
            }
        }
        self.stream.closed().await.map_err(subscription_failure)?;
        Err(CallFailure::transport(
            "closed",
            "summarizer subscription closed",
            false,
        ))
    }
}

fn subscription_failure(error: CallError) -> CallFailure {
    match error {
        CallError::Module(error) => CallFailure::OwnerRefused {
            code: error.code,
            message: error.message,
        },
        other => transport(other),
    }
}

pub(super) fn decode_wrapup_start(
    reply: WireReply,
) -> CallResult<Answer<WrapUpStart, WrapUpRefusal>> {
    match reply {
        WireReply::Result(result) => Ok(Answer::Accepted(match result["outcome"].as_str() {
            Some("scheduled") => WrapUpStart::Scheduled {
                total_messages: result["total_messages"]
                    .as_u64()
                    .ok_or(CallFailure::UnreadableReply)?,
            },
            Some("nothing_to_do") => WrapUpStart::NothingToDo {
                through_message_id: match result.get("through_message_id") {
                    Some(Value::Null) => None,
                    Some(id) => Some(text(id)?.into()),
                    None => return Err(CallFailure::UnreadableReply),
                },
            },
            _ => return Err(CallFailure::UnreadableReply),
        })),
        WireReply::Error(error) => {
            use WrapUpRefusalKind::*;
            let detail = error.get("detail");
            let kind = match text(&error["code"])? {
                "session_unknown" => SessionUnknown,
                "session_moving" => SessionMoving,
                "session_moved" => SessionMoved,
                "chat_held" => ChatHeld,
                "summarizer_off" => SummarizerOff,
                "request_conflict" => RequestConflict,
                "no_safe_boundary" => NoSafeBoundary,
                "not_ready" => match error["detail"]["retry"].as_bool() {
                    Some(true) => NotReady,
                    Some(false) if error["detail"]["cause"] == "transcript_behind" => {
                        TranscriptBehind
                    }
                    _ => return Err(owner_refusal(&error)?),
                },
                _ => return Err(owner_refusal(&error)?),
            };
            Ok(Answer::Refused(WrapUpRefusal::Owner {
                kind,
                message: error["message"]
                    .as_str()
                    .ok_or(CallFailure::UnreadableReply)?
                    .into(),
                detail: detail.cloned(),
            }))
        }
    }
}

pub(super) fn decode_summarizer_read(reply: WireReply) -> CallResult<SummarizerRead> {
    let mut result = reply.result()?;
    if result["state"] != "ready" || result["section"] != "summarizer" {
        return Err(CallFailure::UnreadableReply);
    }
    let progress = result
        .get_mut("row")
        .and_then(|row| row.get_mut("summarizer"))
        .ok_or(CallFailure::UnreadableReply)?
        .take();
    let status = match progress["wrapup"]["ended"].as_str() {
        Some("finished") => WrapUpStatus::Finished {
            through_message_id: text(&progress["wrapup"]["through_message_id"])
                .ok()
                .map(str::to_owned),
        },
        Some("stopped") => WrapUpStatus::Stopped,
        Some(_) => return Err(CallFailure::UnreadableReply),
        None => match progress["state"].as_str() {
            Some("idle" | "running") => WrapUpStatus::Running,
            // A cause such as `totals_unsynced` means the provider couldn't
            // check the limit, not that it confirmed the money ran out.
            Some("waiting") if progress["on"] == "spend_limit" && progress["cause"].is_null() => {
                WrapUpStatus::SpendLimit {
                    until_ms: progress["until_ms"]
                        .as_u64()
                        .and_then(|ms| i64::try_from(ms).ok()),
                }
            }
            Some("waiting" | "paused") => WrapUpStatus::Waiting {
                until_ms: progress["until_ms"].as_i64(),
            },
            _ => return Err(CallFailure::UnreadableReply),
        },
    };
    Ok(SummarizerRead { progress, status })
}

pub(super) fn decode_move_check(reply: WireReply) -> CallResult<MoveCheck> {
    match reply {
        WireReply::Result(result) if result["state"] == "running" => Ok(MoveCheck::Running {
            retry_after_ms: result["retry_after_ms"]
                .as_u64()
                .ok_or(CallFailure::UnreadableReply)?,
        }),
        WireReply::Result(mut result) => match result["ok"].as_bool() {
            Some(true) if result["messages"].is_u64() && result["summaries"].is_u64() => {
                Ok(match result["prompt_tokens"].as_u64() {
                    Some(prompt_tokens) => MoveCheck::OkWithPromptTokens { prompt_tokens },
                    None => MoveCheck::Ok,
                })
            }
            Some(false) => match result.get_mut("obstacles").map(Value::take) {
                Some(Value::Array(obstacles)) => Ok(MoveCheck::Refused(bound_obstacles(obstacles))),
                _ => Err(CallFailure::UnreadableReply),
            },
            _ => Err(CallFailure::UnreadableReply),
        },
        WireReply::Error(error) => match text(&error["code"])? {
            "busy" => Ok(MoveCheck::Busy),
            // `session_moved`: the chat was released to another computer or archived;
            // a switch can never proceed from here, so it stops rather than retries.
            "chat_held" | "session_already_moved" | "session_moved" => {
                refusal_body(&error).map(MoveCheck::OwnerRefused)
            }
            code if refuses_the_list(code) => refusal_body(&error).map(MoveCheck::OwnerRefused),
            _ => Err(owner_refusal(&error)?),
        },
    }
}

fn bound_obstacles(obstacles: Vec<Value>) -> MoveCheckRefusal {
    const MAX_OBSTACLES: usize = 20;
    // Reserve room for the JSON envelope and the marker (omitted if nothing is dropped).
    const PAYLOAD_BYTES: usize = 4096 - r#"{"obstacles":[],"truncated":true}"#.len();
    let mut buffer = [0; PAYLOAD_BYTES];
    let mut remaining = buffer.as_mut_slice();
    let count = obstacles.len();
    let mut kept = Vec::with_capacity(count.min(MAX_OBSTACLES));
    for obstacle in obstacles.into_iter().take(MAX_OBSTACLES) {
        if !kept.is_empty() {
            let Some((_, rest)) = remaining.split_first_mut() else {
                break;
            };
            remaining = rest;
        }
        // A slice writer runs out of space without building an oversized JSON string.
        if serde_json::to_writer(&mut remaining, &obstacle).is_err() {
            break;
        }
        kept.push(obstacle);
    }
    MoveCheckRefusal {
        truncated: kept.len() < count,
        obstacles: kept,
    }
}

pub(super) fn decode_move_run(reply: WireReply) -> CallResult<MoveRun> {
    match reply {
        WireReply::Result(result) if result["state"] == "running" => Ok(MoveRun::Running {
            retry_after_ms: result["retry_after_ms"]
                .as_u64()
                .ok_or(CallFailure::UnreadableReply)?,
        }),
        WireReply::Result(mut result) => {
            let source_advanced = result
                .get("source_advanced")
                .map(|v| v.as_bool().ok_or(CallFailure::UnreadableReply))
                .transpose()?
                .unwrap_or(false);
            let view = result["view"].take();
            let tag_checkpoint = result["tag_checkpoint"].take();
            if !view.is_object() || !tag_checkpoint.is_u64() {
                return Err(CallFailure::UnreadableReply);
            }
            Ok(MoveRun::Done {
                view,
                tag_checkpoint,
                source_advanced,
            })
        }
        WireReply::Error(error) => match text(&error["code"])? {
            "not_checked" => Ok(MoveRun::NotChecked),
            "move_incomplete" => Ok(MoveRun::Incomplete {
                rerun: error["detail"]["rerun"]
                    .as_bool()
                    .ok_or(owner_refusal(&error)?)?,
            }),
            "busy" => Ok(MoveRun::Busy),
            "chat_held" => Ok(MoveRun::ChatHeld),
            "session_already_moved" | "session_moved" | "list_gone" => {
                refusal_body(&error).map(MoveRun::Refused)
            }
            code if refuses_the_list(code) => refusal_body(&error).map(MoveRun::Refused),
            _ => Err(owner_refusal(&error)?),
        },
    }
}
