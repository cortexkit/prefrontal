//! Wire clients for the owners of the durable harness move steps.

mod aft;
mod magic_context;
pub(crate) mod model_runner;
mod notices;
mod sealed;
mod thalamus;
pub(crate) use sealed::read_recovery_chat;

use std::{sync::Arc, time::Duration};

use cortexkit_role_llm_runner::ops;
use prefrontal_base::{
    catalog_follower::CatalogConsumer,
    harness_move::{ports::*, DriverRegistry},
    inbox::runner_head::RunnerHeadAdapter,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::{manager_runtime::ManagerRuntime, runner_head_runtime::RuntimeRunnerHeadSender};

const THALAMUS: &str = "thalamus-harness";
const MAGIC_CONTEXT: &str = "magic-context";
const BROCA: &str = "broca";
const CALL_TIMEOUT: Duration = Duration::from_secs(90);
/// An export or import carries the whole chat in one call. One of 98,000 entries
/// took 75 seconds on a fast computer, and a call that is cut off starts over.
const WHOLE_CHAT_TIMEOUT: Duration = Duration::from_secs(15 * 60);
/// Magic Context serves its harness switch steps on this internal service,
/// admitted only to prefrontal; its management surface doesn't carry them.
const MC_HARNESS_SWITCH_SERVICE: &str = "mc-harness-switch/v1";

/// Build on the runtime that will drive the moves. The caller retains the
/// registry so startup, start and cancel always address the same driver.
pub fn registry(runtime: &ManagerRuntime) -> DriverRegistry {
    let runtime = Arc::new(runtime.clone());
    let owners = Arc::new(Clients {
        runtime: Arc::clone(&runtime),
    });
    let sends = RunnerHeadAdapter::new(
        Arc::clone(&runtime.store),
        Arc::new(RuntimeRunnerHeadSender(Arc::clone(&runtime))),
    )
    .with_queue_state(runtime.inbox.runner_queue_state())
    .with_head_catalog(runtime.catalog_policy.clone());
    DriverRegistry::new(
        runtime.store.clone(),
        owners.clone(),
        owners.clone(),
        owners.clone(),
        owners,
        runtime.clone(),
        runtime,
        Arc::new(sends),
    )
}

pub(crate) async fn release_retired_destination(
    runtime: &Arc<ManagerRuntime>,
    switch_id: &str,
    destination: &RunnerHeadBinding,
) -> CallResult<Answer<Release, Refused>> {
    let owners = Clients {
        runtime: Arc::clone(runtime),
    };
    if destination.runner_module == BROCA {
        owners.release(switch_id, &Chat::from(destination)).await
    } else {
        owners.release_thalamus(destination).await
    }
}

struct Clients {
    runtime: Arc<ManagerRuntime>,
}

pub fn restore_chat_client(runtime: Arc<ManagerRuntime>) -> impl RestoreChatRunner {
    Clients { runtime }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RestoreChatHead {
    Present,
    Unknown,
}

#[async_trait::async_trait]
pub trait RestoreChatRunner: Send + Sync + 'static {
    async fn head(
        &self,
        route: &prefrontal_core_store::restored::RestoreChatRoute,
    ) -> Option<RestoreChatHead>;
    async fn leave(
        &self,
        route: &prefrontal_core_store::restored::RestoreChatRoute,
        id: &str,
        key: &str,
    ) -> bool;
    async fn abort(
        &self,
        route: &prefrontal_core_store::restored::RestoreChatRoute,
        id: &str,
        key: &str,
    ) -> Option<prefrontal_core_store::restored::RestoreAbortAnswer>;
}

impl Clients {
    async fn connect(&self) -> CallResult<CatalogConsumer> {
        tokio::time::timeout(
            CALL_TIMEOUT,
            CatalogConsumer::connect(self.runtime.connection_file(), Default::default()),
        )
        .await
        .map_err(|_| CallFailure::transport("timeout", "connecting to Subc timed out", true))?
        .map_err(|error| CallFailure::transport("connect_failed", error.to_string(), true))
    }

    async fn call(
        &self,
        module: &str,
        identity: BindIdentity,
        method: &str,
        params: Value,
    ) -> CallResult<WireReply> {
        self.call_bytes(module, identity, body(method, params)?, options(method))
            .await
    }

    async fn call_bytes(
        &self,
        module: &str,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> CallResult<WireReply> {
        let consumer = self.connect().await?;
        let reply =
            prefrontal_base::route_open::call(&consumer, target(module), identity, body, options)
                .await;
        WireReply::from_call(reply)
    }
}

fn transport(error: CallError) -> CallFailure {
    if let Some(refusal) = prefrontal_base::route_open::refusal_body(&error) {
        return CallFailure::route_refused(refusal.code.clone(), refusal.message.clone());
    }
    if let CallError::RouteDead(body) = error {
        return CallFailure::Transport {
            code: "route_closed",
            owner_code: Some(body.code),
            message: body.message,
            before_dispatch: false,
        };
    }
    let before_dispatch = matches!(
        &error,
        CallError::NotSent(_) | CallError::DaemonTooOld { .. }
    );
    CallFailure::transport("transport", error.to_string(), before_dispatch)
}

fn target(module: &str) -> RouteTarget {
    if module == MAGIC_CONTEXT {
        return RouteTarget::InternalService {
            module_id: module.into(),
            service_id: MC_HARNESS_SWITCH_SERVICE.into(),
        };
    }
    RouteTarget::ManagementSurface {
        module_id: module.into(),
    }
}

fn options(method: &str) -> CallOptions {
    CallOptions {
        timeout: match method {
            ops::HARNESS_MOVE_EXPORT | ops::HARNESS_MOVE_IMPORT => WHOLE_CHAT_TIMEOUT,
            _ => CALL_TIMEOUT,
        },
        ..Default::default()
    }
}

fn body(method: &str, params: Value) -> CallResult<Vec<u8>> {
    serde_json::to_vec(&json!({"method": method, "params": params}))
        .map_err(|_| CallFailure::UnreadableReply)
}

fn value(input: impl Serialize) -> CallResult<Value> {
    serde_json::to_value(input).map_err(|_| CallFailure::UnreadableReply)
}

fn parse<T: DeserializeOwned>(input: Value) -> CallResult<T> {
    serde_json::from_value(input).map_err(|_| CallFailure::UnreadableReply)
}

fn text(input: &Value) -> CallResult<&str> {
    input
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(CallFailure::UnreadableReply)
}

#[derive(Debug)]
enum WireReply {
    Result(Value),
    Error(Value),
}

impl WireReply {
    fn from_call(reply: Result<Vec<u8>, CallError>) -> CallResult<Self> {
        match reply {
            Ok(reply) => Self::decode(&reply),
            Err(CallError::Module(error)) => Self::error(value(error)?),
            Err(error) => Err(transport(error)),
        }
    }

    fn decode(bytes: &[u8]) -> CallResult<Self> {
        let input: Value =
            serde_json::from_slice(bytes).map_err(|_| CallFailure::UnreadableReply)?;
        let object = input.as_object().ok_or(CallFailure::UnreadableReply)?;
        match (
            object.get("result"),
            object.get("error"),
            object.get("code"),
        ) {
            (Some(result), None, None) if result.is_object() => Ok(Self::Result(result.clone())),
            (None, Some(error), None) => Self::error(error.clone()),
            (None, None, Some(_)) => Self::error(input),
            (None, None, None) => Ok(Self::Result(input)),
            _ => Err(CallFailure::UnreadableReply),
        }
    }

    fn error(error: Value) -> CallResult<Self> {
        text(&error["code"])?;
        error["message"]
            .as_str()
            .ok_or(CallFailure::UnreadableReply)?;
        Ok(Self::Error(error))
    }

    fn result(self) -> CallResult<Value> {
        match self {
            Self::Result(result) => Ok(result),
            Self::Error(error) => Err(owner_refusal(&error)?),
        }
    }

    fn answer<T, R>(
        self,
        accepted: impl FnOnce(Value) -> CallResult<T>,
        refused: impl FnOnce(&str) -> Option<R>,
    ) -> CallResult<Answer<T, R>> {
        match self {
            Self::Result(value) => accepted(value).map(Answer::Accepted),
            Self::Error(error) => match refused(text(&error["code"])?) {
                Some(refusal) => Ok(Answer::Refused(refusal)),
                None => Err(owner_refusal(&error)?),
            },
        }
    }

    fn answer_with_refusal<T>(
        self,
        accepted: impl FnOnce(Value) -> CallResult<T>,
        known: impl FnOnce(&str) -> bool,
    ) -> CallResult<Answer<T, Refused>> {
        match self {
            Self::Result(value) => accepted(value).map(Answer::Accepted),
            Self::Error(error) => {
                let refusal = refusal_body(&error)?;
                if known(&refusal.code) {
                    Ok(Answer::Refused(refusal))
                } else {
                    Err(CallFailure::OwnerRefused {
                        code: refusal.code,
                        message: refusal.message,
                    })
                }
            }
        }
    }
}

fn refusal_body(error: &Value) -> CallResult<Refused> {
    Ok(Refused {
        code: text(&error["code"])?.into(),
        message: error["message"]
            .as_str()
            .ok_or(CallFailure::UnreadableReply)?
            .into(),
    })
}

fn owner_refusal(error: &Value) -> CallResult<CallFailure> {
    let Refused { code, message } = refusal_body(error)?;
    Ok(CallFailure::OwnerRefused { code, message })
}

fn move_list(value: Value) -> CallResult<MoveList> {
    let list: MoveList = parse(value)?;
    if list.id.is_empty() || !is_sha256(&list.sha256) {
        return Err(CallFailure::UnreadableReply);
    }
    Ok(list)
}

fn is_sha256(digest: &str) -> bool {
    digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests;
