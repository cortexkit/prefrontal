use std::sync::Arc;

use subc_client_rs::{HandlerOutcome, RequestCtx};

use crate::{
    harness_switch_app, phone_watch, CoreHandler, CoreState, MethodEnvelope, RouteContext,
};

#[path = "agent_configuration_app.rs"]
pub(super) mod agent_configuration_app;
#[path = "agent_person_wrote.rs"]
mod agent_person_wrote;
#[path = "agent_sleep.rs"]
mod agent_sleep;
#[path = "chat_switches.rs"]
pub(crate) mod chat_switches;
#[path = "project_removal/mod.rs"]
pub(crate) mod project_removal;
#[path = "quick_sessions/folder.rs"]
mod quick_session_folder;
#[path = "quick_sessions/mod.rs"]
pub(crate) mod quick_sessions;
#[path = "session_describe.rs"]
pub(crate) mod session_describe;
#[path = "worker_control_app.rs"]
pub(crate) mod worker_control_app;

pub(super) fn operations() -> impl Iterator<Item = subc_protocol::manifest::ManagementOperation> {
    phone_watch::operations()
        .into_iter()
        .chain(agent_configuration_app::operations())
        .chain(project_removal::operations())
        .chain(quick_sessions::operations())
        .chain(std::iter::once(quick_session_folder::operation()))
        .chain([
            chat_switches::operation(),
            agent_sleep::operation(),
            agent_person_wrote::operation(),
        ])
        .chain(session_describe::operations())
        .chain(worker_control_app::operations())
}

/// Operations that check who may call them before general dispatch.
pub(super) enum AppOperation {
    Watch(phone_watch::WatchOp),
    HarnessSwitch,
    AgentConfiguration,
    ProjectRemoval,
    QuickSession,
    QuickSessionFolder,
    AgentPersonWrote,
    ChatSwitches,
    Sleep,
    WorkerControl,
}

/// Whether `principal` is the module that serves the person's chats to the apps.
async fn is_app_server<E>(
    principal: Option<&subc_protocol::Principal>,
    modules: impl std::future::Future<Output = Result<Vec<serde_json::Value>, E>>,
) -> Result<bool, E> {
    let Some(subc_protocol::Principal::Reserved { module_id }) = principal else {
        return Ok(false);
    };
    let modules = modules.await?;
    Ok(prefrontal_base::fetch_plan::app_server::select(&modules) == Some(module_id.as_str()))
}

impl AppOperation {
    pub(super) fn from_method(method: &str) -> Option<Self> {
        phone_watch::WatchOp::from_method(method)
            .map(Self::Watch)
            .or_else(|| quick_sessions::handles(method).then_some(Self::QuickSession))
            .or_else(|| {
                (method == quick_session_folder::METHOD).then_some(Self::QuickSessionFolder)
            })
            .or_else(|| (method == chat_switches::METHOD).then_some(Self::ChatSwitches))
            .or_else(|| (method == agent_sleep::METHOD).then_some(Self::Sleep))
            .or_else(|| (method == agent_person_wrote::METHOD).then_some(Self::AgentPersonWrote))
            .or_else(|| project_removal::handles(method).then_some(Self::ProjectRemoval))
            .or_else(|| worker_control_app::handles(method).then_some(Self::WorkerControl))
            .or_else(|| harness_switch_app::handles(method).then_some(Self::HarnessSwitch))
            .or_else(|| {
                agent_configuration_app::handles(method).then_some(Self::AgentConfiguration)
            })
    }

    pub(super) async fn serve(
        self,
        handler: &CoreHandler,
        ctx: RequestCtx,
        envelope: MethodEnvelope,
        state: Arc<CoreState>,
        route: Option<RouteContext>,
        connection: u64,
    ) -> HandlerOutcome {
        match self {
            Self::ProjectRemoval => {
                project_removal::serve(&state, route.as_ref(), &envelope.method, envelope.params)
                    .await
            }
            Self::QuickSession => {
                quick_sessions::serve(
                    handler,
                    ctx,
                    state,
                    route.as_ref(),
                    &envelope.method,
                    envelope.params,
                    connection,
                )
                .await
            }
            Self::QuickSessionFolder => {
                quick_session_folder::serve(&state, route.as_ref(), envelope.params).await
            }
            Self::ChatSwitches => {
                chat_switches::serve(&state, route.as_ref(), envelope.params).await
            }
            Self::Sleep => agent_sleep::serve(&state, route.as_ref(), envelope.params).await,
            Self::AgentPersonWrote => {
                agent_person_wrote::serve(&state, route.as_ref(), envelope.params).await
            }
            Self::WorkerControl => {
                if let Some(refusal) =
                    crate::breaker_method_gate(state.breaker.as_ref(), &envelope.method)
                {
                    return refusal;
                }
                worker_control_app::serve(
                    &state.manager,
                    route.as_ref(),
                    &envelope.method,
                    envelope.params,
                )
                .await
            }
            // A watch checks the caller as if they had requested the corresponding read.
            Self::Watch(op) => {
                phone_watch::serve(handler, ctx, op, envelope.params, state, route, connection)
                    .await
            }
            Self::HarnessSwitch => {
                harness_switch_app::serve(
                    &state,
                    route.as_ref(),
                    &envelope.method,
                    envelope.params,
                    &handler.inner.connection_file_path,
                )
                .await
            }
            Self::AgentConfiguration => {
                if let Some(refusal) =
                    crate::breaker_method_gate(state.breaker.as_ref(), &envelope.method)
                {
                    return refusal;
                }
                agent_configuration_app::serve(
                    &state.manager,
                    route.as_ref(),
                    &envelope.method,
                    envelope.params,
                )
                .await
            }
        }
    }
}
