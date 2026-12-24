use std::sync::Arc;

use subc_client_rs::{HandlerOutcome, RequestCtx};

use crate::{
    harness_switch_app, phone_watch, CoreHandler, CoreState, MethodEnvelope, RouteContext,
};

#[path = "agent_configuration_app.rs"]
pub(super) mod agent_configuration_app;
#[path = "project_removal/mod.rs"]
pub(crate) mod project_removal;
#[path = "quick_sessions/folder.rs"]
mod quick_session_folder;
#[path = "quick_sessions/mod.rs"]
pub(crate) mod quick_sessions;
#[path = "session_describe.rs"]
pub(crate) mod session_describe;

pub(super) fn operations() -> impl Iterator<Item = subc_protocol::manifest::ManagementOperation> {
    phone_watch::operations()
        .into_iter()
        .chain(agent_configuration_app::operations())
        .chain(project_removal::operations())
        .chain(quick_sessions::operations())
        .chain(std::iter::once(quick_session_folder::operation()))
        .chain(session_describe::operations())
}

/// Operations that check who may call them before general dispatch.
pub(super) enum AppOperation {
    Watch(phone_watch::WatchOp),
    HarnessSwitch,
    AgentConfiguration,
    ProjectRemoval,
    QuickSession,
    QuickSessionFolder,
}

impl AppOperation {
    pub(super) fn from_method(method: &str) -> Option<Self> {
        phone_watch::WatchOp::from_method(method)
            .map(Self::Watch)
            .or_else(|| quick_sessions::handles(method).then_some(Self::QuickSession))
            .or_else(|| {
                (method == quick_session_folder::METHOD).then_some(Self::QuickSessionFolder)
            })
            .or_else(|| project_removal::handles(method).then_some(Self::ProjectRemoval))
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
